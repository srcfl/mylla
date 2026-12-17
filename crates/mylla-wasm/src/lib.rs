//! Minimal WebAssembly bindings around `mylla-core`'s chunk tree walker and BLAKE3 verifier.
//!
//! No `wasm-bindgen` needed: the browser instantiates this tiny `.wasm` module directly with
//! `WebAssembly.instantiate`, uses WebCrypto AES-256-GCM to decrypt each blob with the key from
//! the URL `#fragment`, and feeds every decrypted tree node and chunk here for exact `mylla-core`
//! structural and cryptographic verification.

use std::slice;

use bytes::Bytes;
use mylla_core::{
    chunk::{Content, Part, Walk},
    id::Hash,
};

struct Session {
    walk: Walk,
    expected_size: u64,
    expected_root: Hash,
    seen_size: u64,
    hasher: blake3::Hasher,
}

/// Allocates `len` bytes in linear memory for the host to write input buffers into.
#[unsafe(no_mangle)]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    if len == 0 {
        return std::ptr::dangling_mut();
    }
    let mut buf = Vec::<u8>::with_capacity(len);
    let ptr = buf.as_mut_ptr();
    std::mem::forget(buf);
    ptr
}

/// Frees a buffer previously allocated by [`alloc`].
///
/// # Safety
/// `ptr` must have been returned by `alloc(len)` and not freed yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn dealloc(ptr: *mut u8, len: usize) {
    if len == 0 || ptr.is_null() {
        return;
    }
    // SAFETY: Caller guarantees `ptr` came from `alloc(len)` with capacity `len`.
    unsafe {
        let _ = Vec::from_raw_parts(ptr, 0, len);
    }
}

/// Computes plain BLAKE3(`data[..len]`) and writes the 32-byte digest to `out_ptr`.
///
/// # Safety
/// `data_ptr` must be valid for `len` bytes and `out_ptr` valid for 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn blake3_hash(data_ptr: *const u8, len: usize, out_ptr: *mut u8) {
    // SAFETY: Caller passes valid linear-memory ranges.
    let data = if len == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(data_ptr, len) }
    };
    let hash = blake3::hash(data);
    // SAFETY: Caller passes a 32-byte output buffer.
    unsafe {
        slice::from_raw_parts_mut(out_ptr, 32).copy_from_slice(hash.as_bytes());
    }
}

/// Derives the 12-byte AES-256-GCM nonce for a share item:
/// `blake3::derive_key("mylla send v1 nonce", share_id || label)[..12]`.
///
/// # Safety
/// `input_ptr` must be valid for `input_len` bytes and `out_12_ptr` valid for 12 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn derive_nonce(input_ptr: *const u8, input_len: usize, out_12_ptr: *mut u8) {
    // SAFETY: Caller passes valid linear-memory ranges.
    let input = if input_len == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(input_ptr, input_len) }
    };
    let derived = blake3::derive_key("mylla send v1 nonce", input);
    // SAFETY: Caller passes a 12-byte output buffer.
    unsafe {
        slice::from_raw_parts_mut(out_12_ptr, 12).copy_from_slice(&derived[..12]);
    }
}

/// Starts a verified chunk-tree walk for a file of `(size_lo, size_hi)` bytes with 32-byte `tree`
/// and `root` hashes. Returns an opaque handle, or `0` on invalid metadata.
///
/// # Safety
/// `tree_ptr` and `root_ptr` must each be valid for 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn walk_new(
    size_lo: u32,
    size_hi: u32,
    tree_ptr: *const u8,
    root_ptr: *const u8,
) -> *mut u8 {
    let size = u64::from(size_lo) | (u64::from(size_hi) << 32);
    // SAFETY: Caller passes 32-byte hash buffers.
    let tree_bytes: [u8; 32] = unsafe { slice::from_raw_parts(tree_ptr, 32) }
        .try_into()
        .unwrap_or([0; 32]);
    let root_bytes: [u8; 32] = unsafe { slice::from_raw_parts(root_ptr, 32) }
        .try_into()
        .unwrap_or([0; 32]);
    let content = Content {
        size,
        exec: false,
        tree: Hash(tree_bytes),
        root: Hash(root_bytes),
    };
    let Ok(walk) = Walk::new(&content) else {
        return std::ptr::null_mut();
    };
    let session = Box::new(Session {
        walk,
        expected_size: size,
        expected_root: Hash(root_bytes),
        seen_size: 0,
        hasher: blake3::Hasher::new(),
    });
    Box::into_raw(session).cast()
}

/// Returns the next required part of the file:
/// - `0`: walk complete (call [`walk_finish`])
/// - `1`: tree node (32-byte hash written to `out_hash_ptr`)
/// - `2`: data chunk (32-byte hash written to `out_hash_ptr`)
///
/// # Safety
/// `handle` must be a live handle from [`walk_new`], and `out_hash_ptr` valid for 32 bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn walk_next(handle: *mut u8, out_hash_ptr: *mut u8) -> u32 {
    if handle.is_null() {
        return 0;
    }
    // SAFETY: Caller passes a valid session handle.
    let session = unsafe { &mut *handle.cast::<Session>() };
    match session.walk.next_part() {
        None => 0,
        Some(Part::Node(id)) => {
            // SAFETY: Caller passes a 32-byte buffer.
            unsafe {
                slice::from_raw_parts_mut(out_hash_ptr, 32).copy_from_slice(&id.0);
            }
            1
        }
        Some(Part::Chunk(id)) => {
            // SAFETY: Caller passes a 32-byte buffer.
            unsafe {
                slice::from_raw_parts_mut(out_hash_ptr, 32).copy_from_slice(&id.0);
            }
            2
        }
    }
}

/// Feeds a decrypted tree node into the walker and verifies both its BLAKE3 hash and tree bounds.
/// Returns `1` on success, `0` on failure.
///
/// # Safety
/// `handle` must be valid, and `node_ptr` valid for `len` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn walk_enter_node(handle: *mut u8, node_ptr: *const u8, len: usize) -> u32 {
    if handle.is_null() {
        return 0;
    }
    // SAFETY: Caller passes valid session handle and buffer.
    let session = unsafe { &mut *handle.cast::<Session>() };
    let data = if len == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(node_ptr, len) }
    };
    u32::from(session.walk.enter(Bytes::copy_from_slice(data)).is_ok())
}

/// Verifies a decrypted chunk against its 32-byte `expected_hash_ptr` and updates the running
/// whole-file BLAKE3 hash and byte counter. Returns `1` on success, `0` on mismatch/overflow.
///
/// # Safety
/// `handle` must be valid, `expected_hash_ptr` valid for 32 bytes, `chunk_ptr` valid for `len`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn walk_verify_chunk(
    handle: *mut u8,
    expected_hash_ptr: *const u8,
    chunk_ptr: *const u8,
    len: usize,
) -> u32 {
    if handle.is_null() {
        return 0;
    }
    // SAFETY: Caller passes valid pointers.
    let session = unsafe { &mut *handle.cast::<Session>() };
    let expected = unsafe { slice::from_raw_parts(expected_hash_ptr, 32) };
    let data = if len == 0 {
        &[]
    } else {
        unsafe { slice::from_raw_parts(chunk_ptr, len) }
    };
    let actual = blake3::hash(data);
    if actual.as_bytes() != expected {
        return 0;
    }
    let Some(next_size) = session.seen_size.checked_add(len as u64) else {
        return 0;
    };
    if next_size > session.expected_size {
        return 0;
    }
    session.seen_size = next_size;
    session.hasher.update(data);
    1
}

/// Finalizes the walk: checks that total verified bytes equal `expected_size` and the whole-file
/// BLAKE3 digest equals `expected_root`. Returns `1` if valid, `0` otherwise.
///
/// # Safety
/// `handle` must be a live handle from [`walk_new`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn walk_finish(handle: *mut u8) -> u32 {
    if handle.is_null() {
        return 0;
    }
    // SAFETY: Caller passes a valid session handle.
    let session = unsafe { &*handle.cast::<Session>() };
    let root = Hash(session.hasher.finalize().into());
    u32::from(session.seen_size == session.expected_size && root == session.expected_root)
}

/// Frees a walk session created by [`walk_new`].
///
/// # Safety
/// `handle` must be a live handle from [`walk_new`] and not freed yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn walk_free(handle: *mut u8) {
    if handle.is_null() {
        return;
    }
    // SAFETY: Reconstructs the Box allocated in `walk_new`.
    unsafe {
        let _ = Box::from_raw(handle.cast::<Session>());
    }
}
