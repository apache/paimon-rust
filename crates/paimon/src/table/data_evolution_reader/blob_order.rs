// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Java's splitFieldBunches builds a HashMap<Integer, BlobFileBunch> with
//! computeIfAbsent. Its first value supplies row tracking. The file reader
//! needs only the field IDs, never another copy of the file metadata.

use std::collections::HashMap;

fn hash(id: i32) -> i32 {
    id ^ ((id as u32 >> 16) as i32)
}

fn bucket(id: i32, capacity: usize) -> usize {
    hash(id) as usize & (capacity - 1)
}

/// Most tables cannot reach the resize or tree thresholds. Source indices
/// increase on insertion, and computeIfAbsent prepends to a list bin.
pub(super) fn first_source(
    sources: &HashMap<i32, usize>,
    lookups: impl Iterator<Item = i32>,
) -> Option<usize> {
    if sources.len() < 8 {
        return sources
            .iter()
            .min_by_key(|&(&id, &source)| (bucket(id, 16), std::cmp::Reverse(source)))
            .map(|(_, &source)| source);
    }

    let mut bins: Vec<Bin> = (0..16).map(|_| Bin::default()).collect();
    let mut size = 0;
    for id in lookups {
        // Check before every lookup, including repeated fields in rolled files.
        if size > bins.len() * 3 / 4 {
            grow(&mut bins);
        }
        let capacity = bins.len();
        let bin = &mut bins[bucket(id, capacity)];
        if bin.keys.contains(&id) {
            continue;
        }
        size += 1;
        if bin.tree.is_some() {
            bin.insert_tree(id);
        } else {
            bin.keys.insert(0, id);
            if bin.keys.len() >= 8 {
                if capacity < 64 {
                    grow(&mut bins);
                } else {
                    bin.treeify();
                }
            }
        }
    }
    bins.iter()
        .find_map(|bin| bin.keys.first())
        .map(|id| sources[id])
}

#[derive(Default)]
struct Bin {
    // Iteration order is independent of the in-order tree traversal.
    keys: Vec<i32>,
    tree: Option<Box<Tree>>,
}

impl Bin {
    fn treeify(&mut self) {
        let mut tree = Tree::default();
        for &id in &self.keys {
            tree.insert(id);
        }
        self.move_to_front(tree.root_key());
        self.tree = Some(Box::new(tree));
    }

    fn insert_tree(&mut self, id: i32) {
        let tree = self.tree.as_mut().unwrap();
        let parent = tree.insert(id).unwrap();
        let root = tree.root_key();
        let index = self.keys.iter().position(|&k| k == parent).unwrap();
        self.keys.insert(index + 1, id);
        self.move_to_front(root);
    }

    fn move_to_front(&mut self, root: i32) {
        let pos = self.keys.iter().position(|&k| k == root).unwrap();
        self.keys[..=pos].rotate_right(1);
    }
}

fn grow(bins: &mut Vec<Bin>) {
    let capacity = bins.len();
    for i in 0..capacity {
        let bin = &mut bins[i];
        let mut high = Bin::default();
        bin.keys.retain(|&id| {
            let low = (hash(id) as usize & capacity) == 0;
            if !low {
                high.keys.push(id);
            }
            low
        });
        // A tree that lands entirely on one side retains its root. Split
        // trees are rebuilt in iteration order unless small enough for a list.
        if bin.tree.is_some() && !high.keys.is_empty() {
            if bin.keys.is_empty() {
                high.tree = bin.tree.take();
            } else {
                bin.tree = None;
                if bin.keys.len() > 6 {
                    bin.treeify();
                }
                if high.keys.len() > 6 {
                    high.treeify();
                }
            }
        }
        bins.push(high);
    }
}

// Insertion-only red-black tree for JDK tree bins. Index 0 is a black
// sentinel. Distinct integer keys have distinct spread hashes.
#[derive(Default)]
struct Node {
    key: i32,
    parent: usize,
    child: [usize; 2],
    red: bool,
}

#[derive(Default)]
struct Tree {
    nodes: Vec<Node>,
    root: usize,
}

impl Tree {
    fn root_key(&self) -> i32 {
        self.nodes[self.root].key
    }

    fn insert(&mut self, key: i32) -> Option<i32> {
        if self.root == 0 {
            self.nodes.push(Node::default());
            self.nodes.push(Node {
                key,
                ..Node::default()
            });
            self.root = 1;
            return None;
        }
        let mut parent = self.root;
        let side = loop {
            let node = &self.nodes[parent];
            let side = usize::from(hash(key) > hash(node.key));
            if node.child[side] == 0 {
                break side;
            }
            parent = node.child[side];
        };
        let index = self.nodes.len();
        self.nodes.push(Node {
            key,
            parent,
            red: true,
            ..Node::default()
        });
        self.nodes[parent].child[side] = index;
        self.balance(index);
        Some(self.nodes[parent].key)
    }

    fn balance(&mut self, mut node: usize) {
        loop {
            let parent = self.nodes[node].parent;
            if !self.nodes[parent].red {
                break;
            }
            let grand = self.nodes[parent].parent;
            let side = usize::from(self.nodes[grand].child[1] == parent);
            let uncle = self.nodes[grand].child[1 - side];
            if self.nodes[uncle].red {
                self.nodes[parent].red = false;
                self.nodes[uncle].red = false;
                self.nodes[grand].red = true;
                node = grand;
                continue;
            }
            if self.nodes[parent].child[side] != node {
                self.rotate(parent, 1 - side);
            }
            let pivot = self.nodes[grand].child[side];
            self.nodes[pivot].red = false;
            self.nodes[grand].red = true;
            self.rotate(grand, side);
            break;
        }
        self.nodes[self.root].red = false;
    }

    fn rotate(&mut self, node: usize, side: usize) {
        let parent = self.nodes[node].parent;
        let pivot = self.nodes[node].child[side];
        let middle = self.nodes[pivot].child[1 - side];
        self.nodes[node].child[side] = middle;
        if middle != 0 {
            self.nodes[middle].parent = node;
        }
        self.nodes[pivot].parent = parent;
        if parent == 0 {
            self.root = pivot;
        } else {
            let old_side = usize::from(self.nodes[parent].child[1] == node);
            self.nodes[parent].child[old_side] = pivot;
        }
        self.nodes[node].parent = pivot;
        self.nodes[pivot].child[1 - side] = node;
    }
}
