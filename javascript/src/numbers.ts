// Convenience classes to allow users to strictly specify the number type they want

import { INT, UINT, F64 } from "./constants.js"

/**
 * Wraps a number so that it is stored in a document as a signed 64-bit
 * integer.
 *
 * @remarks
 * Plain JavaScript numbers are stored as integers when they are whole and as
 * 64-bit floats otherwise. Assign an `Int`, {@link Uint} or {@link Float64}
 * inside a {@link change} callback to choose the stored type explicitly. When
 * read back from the document the value is a plain `number`.
 *
 * The constructor throws a `RangeError` if `value` is not a safe integer.
 */
export class Int {
  /** The wrapped integer. */
  value: number

  constructor(value: number) {
    if (
      !(
        Number.isInteger(value) &&
        value <= Number.MAX_SAFE_INTEGER &&
        value >= Number.MIN_SAFE_INTEGER
      )
    ) {
      throw new RangeError(`Value ${value} cannot be a uint`)
    }
    this.value = value
    Reflect.defineProperty(this, INT, { value: true })
    Object.freeze(this)
  }
}

/**
 * Wraps a number so that it is stored in a document as an unsigned 64-bit
 * integer. When read back from the document the value is a plain `number`.
 *
 * @remarks
 * The constructor throws a `RangeError` if `value` is not a non-negative safe
 * integer.
 */
export class Uint {
  /** The wrapped unsigned integer. */
  value: number

  constructor(value: number) {
    if (
      !(
        Number.isInteger(value) &&
        value <= Number.MAX_SAFE_INTEGER &&
        value >= 0
      )
    ) {
      throw new RangeError(`Value ${value} cannot be a uint`)
    }
    this.value = value
    Reflect.defineProperty(this, UINT, { value: true })
    Object.freeze(this)
  }
}

/**
 * Wraps a number so that it is stored in a document as a 64-bit float, even
 * if it is a whole number. When read back from the document the value is a
 * plain `number`.
 *
 * @remarks
 * The constructor throws a `RangeError` if `value` is not a number.
 */
export class Float64 {
  /** The wrapped floating point number. */
  value: number

  constructor(value: number) {
    if (typeof value !== "number") {
      throw new RangeError(`Value ${value} cannot be a float64`)
    }
    this.value = value || 0.0
    Reflect.defineProperty(this, F64, { value: true })
    Object.freeze(this)
  }
}
