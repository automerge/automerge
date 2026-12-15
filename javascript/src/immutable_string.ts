import { IMMUTABLE_STRING } from "./constants.js"

/**
 * A string which is stored in a document as a single scalar value rather
 * than as collaborative text.
 *
 * @remarks
 * A plain JavaScript string assigned to a document becomes a text object,
 * which can be edited concurrently character by character, for example with
 * {@link splice}. Wrap a string in an `ImmutableString` when it should
 * instead be replaced as a whole, so that concurrent assignments conflict like
 * any other scalar value. Reading such a value from a document returns an
 * `ImmutableString`. Use {@link isImmutableString} to detect one.
 *
 * This class was formerly called `RawString`.
 *
 * @example
 * ```ts
 * doc = Automerge.change(doc, d => {
 *   d.id = new Automerge.ImmutableString("abc-123")
 * })
 * ```
 */
export class ImmutableString {
  // Used to detect whether a value is a ImmutableString object rather than using an instanceof check
  /**
   * Marks this object as an `ImmutableString`. Use {@link isImmutableString}
   * to test for one rather than reading this property.
   */
  [IMMUTABLE_STRING] = true
  /** The string value. */
  val: string
  constructor(val: string) {
    this.val = val
  }

  /**
   * Returns the content of the ImmutableString object as a simple string
   */
  toString(): string {
    return this.val
  }

  /**
   * Returns the content as a simple string, so that a JSON serialization of an
   * Automerge document represents the value as an ordinary string.
   */
  toJSON(): string {
    return this.val
  }
}
