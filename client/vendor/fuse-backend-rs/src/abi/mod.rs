// Copyright (C) 2020 Alibaba Cloud. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Modified by the Bloom authors (2026) for bloom-fs-fuse-backend, a fork of fuse-backend-rs 0.12.1: removed the `virtio_fs` module declaration (feature `virtiofs`, whose code is not in this fork).
// See NOTICE and README.md at the root of this crate.

//! Fuse Application Binary Interfaces(ABI).

/// Linux Fuse Application Binary Interfaces.
#[cfg(target_os = "linux")]
#[path = "fuse_abi_linux.rs"]
pub mod fuse_abi;

/// MacOS Fuse Application Binary Interfaces.
#[cfg(target_os = "macos")]
#[path = "fuse_abi_macos.rs"]
pub mod fuse_abi;
