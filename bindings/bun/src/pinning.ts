import { native } from "./native.ts";

/**
 * Keeps this thread on one processor, by its number in Linux. The garbage collector's threads stay free.
 *
 * It helps on a busy machine, if something else also keeps other programs off that processor. In a container it
 * has to be one that the container may use.
 */
export function pinThread(processor: number): void {
  if (!Number.isInteger(processor) || processor < 0 || !native.pin(processor)) {
    throw new RangeError(`this thread can't run on processor ${processor}`);
  }
}
