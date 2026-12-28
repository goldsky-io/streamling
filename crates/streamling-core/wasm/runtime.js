// Runtime for user-provided JS/TS script transforms. Reads Arrow IPC input
// bytes from the host, runs the user's `invoke(row)` function once per input
// row, and writes the result back to the host.
//
// Runs the user function over every input row, collects the returned row
// objects, and writes them as newline-delimited JSON (one JSON object per
// output row) via `Host.outputString`. The Rust side knows the output schema
// (declared `schema:` or the input schema) and decodes this JSON directly
// against it with arrow_json.
//
// `patch_text_decoder.js` is imported first so its `TextDecoder.prototype.decode`
// patch is installed before flechette's own module-scope decoder is created
// (flechette builds a `TextDecoder` at module load, in util/strings.js).
import { TextDecoder } from "./patch_text_decoder.js";
import { plainRow, readRows } from "./rows.js";
import { Int64Batch } from "@uwdata/flechette/src/batch.js";

globalThis.TextDecoder = TextDecoder;

// A script gets a 64-bit integer as a number if one holds it exactly, else as a BigInt. Flechette
// compares BigInts with numbers for that, and QuickJS orders negative ones wrongly.
Int64Batch.prototype.value = function (index) {
  const value = this.values[index];
  const number = Number(value);
  return Number.isSafeInteger(number) ? number : value;
};

// JSON.stringify throws on BigInt; writing it as a string lets the Rust
// decoder parse it into int64/decimal_arb columns.
BigInt.prototype.toJSON = function () {
  return this.toString();
};

// Flechette exposes numeric lists as typed arrays; JSON needs regular arrays. A script does not see
// this method, and a replacer function would be called for every value.
const TypedArray = Object.getPrototypeOf(Uint8Array);
function toNdjson(rows) {
  TypedArray.prototype.toJSON = function () {
    return Array.from(this);
  };
  try {
    // One pass; repeated `+=` concatenation would copy the growing string on every row. arrow_json
    // doesn't need a trailing newline after the last row.
    return rows.map((row) => JSON.stringify(row)).join("\n");
  } finally {
    delete TypedArray.prototype.toJSON;
  }
}

// `eval(code)` compiles the user's script into a callable function. The
// compiled function is cached per plugin instance (keyed by the raw code
// string) so a script is only compiled once, not once per invoke() call.
const compiledFnCache = new Map();
function getCompiledFn(code) {
  let fn = compiledFnCache.get(code);
  if (!fn) {
    fn = eval("(" + code + ")");
    compiledFnCache.set(code, fn);
  }
  return fn;
}

function invoke() {
  try {
    const code = Config.get("code");
    const fn = getCompiledFn(code);

    const inputBytes = Host.inputBytes();
    // flechette expects a Uint8Array, not a raw ArrayBuffer.
    const inputUint8Array =
      inputBytes instanceof Uint8Array
        ? inputBytes
        : new Uint8Array(inputBytes);

    let inputTable;
    try {
      inputTable = readRows(inputUint8Array);
    } catch (error) {
      throw new Error(
        `Failed to decode Arrow IPC input: ${error.message}${
          error.stack ? "\n" + error.stack : ""
        }`
      );
    }

    const results = collectResults(fn, inputTable);
    const out = fixLoneSurrogates(toNdjson(results));

    return Host.outputString(out);
  } catch (error) {
    throw new Error(
      `script runtime error: ${error.message}${
        error.stack ? "\n" + error.stack : ""
      }`
    );
  }
}

// Runs the user function over every input row and returns the resulting
// row-object array: returning null filters a row out, returning an array
// expands one input row into many output rows. `_gs_op` is always copied
// over from the input row when the input has it, even if the user's
// function doesn't include it in its returned row; otherwise, when the
// returned row doesn't set `_gs_op` (or sets it to null/undefined), it
// defaults to "i" (insert).
function collectResults(fn, inputTable) {
  const results = [];

  for (let i = 0; i < inputTable.numRows; i++) {
    let inputObj;
    try {
      inputObj = inputTable.row(i);
    } catch (error) {
      throw new Error(
        `Failed to get row ${i} from table: ${error.message}${
          error.stack ? "\n" + error.stack : ""
        }`
      );
    }
    try {
      const result = fn(inputObj);

      if (result === null) {
        continue;
      }

      if (Array.isArray(result)) {
        for (let j = 0; j < result.length; j++) {
          const row = result[j];

          if (row === null) {
            continue;
          }

          if (typeof row !== "object") {
            throw new Error(
              `Script must return an object, null, or array of objects. Array element at index ${j} is ${typeof row}`
            );
          }

          results.push(outputRow(row, inputTable, i));
        }
        continue;
      }

      if (typeof result !== "object") {
        throw new Error(
          `Script must return an object, null, or array of objects, got ${typeof result}`
        );
      }

      results.push(outputRow(result, inputTable, i));
    } catch (error) {
      throw new Error(formatError(error, inputObj, i + 1));
    }
  }

  return results;
}

// JSON or a JavaScript number does not hold every value of the `kept` columns exactly. Where the
// script left such a value as it was, the output has the number of its input row in its place, and the
// host copies the value from there (see `KEPT_PREFIX` in `wasm_runner.rs`).
function outputRow(result, { columns, kept }, i) {
  const row = plainRow(result);
  if (columns._gs_op) {
    row._gs_op = columns._gs_op.at(i);
  } else {
    row._gs_op ??= "i";
  }

  let output = row;
  for (const name of kept) {
    if (row[name] != null && isSame(row[name], columns[name].at(i))) {
      if (output === row) output = { ...row };
      output[name] = undefined;
      output["_gs_kept_" + name] = i;
    }
  }
  return output;
}

function isSame(a, b) {
  if (typeof a !== "object" || typeof b !== "object" || a === null || b === null) {
    return Object.is(a, b);
  }
  if (ArrayBuffer.isView(a) && ArrayBuffer.isView(b)) {
    return a.constructor === b.constructor && a.length === b.length && base64(a) === base64(b);
  }
  const keys = Object.keys(b);
  return keys.length === Object.keys(a).length && keys.every((key) => isSame(a[key], b[key]));
}

// Native code, unlike a loop over the bytes, which takes 10 times as long.
function base64(array) {
  return Host.arrayBufferToBase64(array.slice().buffer);
}

// JSON.stringify writes an unpaired UTF-16 surrogate (half of a 4-byte
// character truncated or otherwise produced without its partner) as a
// lowercase `\udXXX`-style escape, and a valid surrogate pair as raw
// characters. The Rust JSON decoder rejects a lone surrogate escape, so
// replace each one with the U+FFFD replacement character escape -- the same
// result `TextEncoder` gives when it encodes a lone surrogate. A user string
// containing a literal backslash is written as `\\`, so this only matches an
// escape preceded by an even number of backslashes (an odd count means the
// backslash belongs to the user's text, not the start of a real escape).
//
// The regex scan below walks the whole output string, which is expensive in
// QuickJS on a large batch. A lone surrogate is rare, so a plain substring
// check skips the regex entirely in the common case where there's nothing
// to fix.
function fixLoneSurrogates(json) {
  if (json.indexOf("\\ud") === -1) {
    return json;
  }
  return json.replace(/(?<!\\)((?:\\\\)*)\\ud[89a-f][0-9a-f]{2}/g, "$1\\ufffd");
}

function truncateString(str, maxLength) {
  if (str.length > maxLength) {
    return `${str.substring(0, maxLength)}... (truncated, total length: ${
      str.length
    })`;
  }
  return str;
}

function formatError(error, input, lineNumber) {
  const MAX_INPUT_LENGTH = 1000;
  const errorType = error.constructor.name;
  let commonIssues = [];

  if (errorType === "TypeError") {
    commonIssues = [
      "Check if you're accessing properties that exist in the input",
      "Verify you're not trying to call methods on undefined values",
      "Ensure all required properties are present in the input",
    ];
  } else if (errorType === "SyntaxError") {
    commonIssues = [
      "Check for syntax errors in your script",
      "Verify all brackets and parentheses are properly closed",
      "Ensure all statements end with semicolons",
    ];
  } else {
    commonIssues = [
      "Check if your script returns a valid JSON object, null, or array of objects",
      "Verify all required properties are present",
      "Ensure no circular references in the returned object",
      "Check for undefined or null values in required fields",
      "Nested structures (objects, arrays) are supported in return values",
      "Return an array to expand one input row into multiple output rows",
    ];
  }

  let formattedError = `Error: ${error.message}\n\n`;
  formattedError += `Line: ${lineNumber}\n\n`;

  if (error.stack) {
    formattedError += `Stack trace:\n${error.stack}\n\n`;
  }

  let inputDataDisplay;
  try {
    const inputJson = JSON.stringify(input, null, 2);
    inputDataDisplay = truncateString(inputJson, MAX_INPUT_LENGTH);
  } catch (e) {
    inputDataDisplay = truncateString(String(input), MAX_INPUT_LENGTH);
  }

  formattedError += `Input data:\n${inputDataDisplay}\n\n`;

  formattedError += "Common issues:\n";
  commonIssues.forEach((issue) => {
    formattedError += `- ${issue}\n`;
  });

  return formattedError;
}

module.exports = { invoke };
