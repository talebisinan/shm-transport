/** What a negative result of `exchange` means. `native/src/lib.rs` has the same numbers. */
export const Status = {
  Disconnected: -1,
  TooLarge: -2,
  Corrupted: -3,
  Failed: -4,
  Closed: -5,
} as const;
