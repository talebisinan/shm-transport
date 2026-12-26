use std::io;

/// Keeps the current thread on one processor, by its number in Linux.
///
/// A polling thread that Linux moves to another processor loses its caches and some microseconds. This doesn't
/// keep other threads off that processor, which only the machine's administrator can do. In a container it has
/// to be one that the container may use.
pub fn pin_current_thread(processor: usize) -> io::Result<()> {
    crate::sys::pin_current_thread(processor)
}
