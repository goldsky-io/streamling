// The input rows of a script. A row reads a column from the Arrow batch when the script uses it, and
// is otherwise a plain object: the script can change, spread, list and return it.
import { tableFromIPC } from "@uwdata/flechette";
import {
  BinaryBatch,
  BinaryViewBatch,
  DirectBatch,
  FixedBinaryBatch,
  LargeBinaryBatch,
  StructBatch,
} from "@uwdata/flechette/src/batch.js";

// Flechette returns numbers and bytes as views of the batch. A script can write into the arrays that
// it gets, so make them copies.
for (const [{ prototype }, method] of [
  [DirectBatch, "slice"],
  [BinaryBatch, "value"],
  [BinaryViewBatch, "value"],
  [FixedBinaryBatch, "value"],
  [LargeBinaryBatch, "value"],
]) {
  const read = prototype[method];
  prototype[method] = function (...args) {
    const array = read.apply(this, args);
    return ArrayBuffer.isView(array) ? array.slice() : array;
  };
}

const ROW = Symbol("row");
const INDEX = Symbol("index");

function Target(index) {
  this[INDEX] = index;
}
Target.prototype = Object.create(Object.prototype, {
  toJSON: {
    value() {
      return plainRow(this);
    },
  },
});

// The plain object behind `row`, with all its columns. An object that a script made is one already.
export function plainRow(row) {
  return row[ROW] ?? row;
}

// Reads a batch. The runtime reads the values of the columns that the host names in `_gs_kept` again
// after the script.
export function readRows(ipc) {
  const { schema, names, children, numRows } = tableFromIPC(ipc);
  const kept = JSON.parse(schema.metadata.get("_gs_kept"));
  const batches = children.map((column) => column.data[0]);
  batches.forEach(useRows);
  const columns = columnsByName(names, batches);
  for (const name of kept) rememberLast(columns[name]);
  return { numRows, columns, kept, row: rowFactory(columns) };
}

// Makes the second read of a value cheap: a timestamp takes several BigInt operations.
function rememberLast(batch) {
  const read = batch.at;
  let lastIndex, last;
  batch.at = (index) => {
    if (index === lastIndex) return last;
    const value = read.call(batch, index);
    // A script can change an object.
    if (typeof value !== "object") {
      lastIndex = index;
      last = value;
    }
    return value;
  };
}

// The first column of each name.
function columnsByName(names, batches) {
  const columns = Object.create(null);
  names.forEach((name, i) => (columns[name] ??= batches[i]));
  return columns;
}

// Makes the structs inside `batch` rows too.
function useRows(batch) {
  if (batch instanceof StructBatch) {
    batch.value = rowFactory(columnsByName(batch.names, batch.children));
  }
  // Without the function around `value` that flechette has for a batch without nulls.
  if (!batch.nullCount) batch.at = batch.value;
  batch.children?.forEach(useRows);
}

// Returns a function that makes the row at an index of `columns`: a proxy of the plain object.
//
// `target[INDEX]` is the index of the row, or its complement once the target has a value of its own,
// which spares most reads a look at the target. A complete target has none.
function rowFactory(columns) {
  const names = Object.keys(columns);
  const batches = Object.values(columns);

  const traps = {
    get(target, key) {
      const column = columns[key];
      let index = target[INDEX];
      if (!(index >= 0)) {
        if (index === undefined || Object.hasOwn(target, key)) return key === ROW ? target : target[key];
        index = ~index;
      }
      if (column === undefined) return key === ROW ? complete(target) : target[key];
      const value = column.at(index);
      // A script can change an object, so it has to get the same one again.
      if (typeof value === "object" && value !== null) traps.set(target, key, value);
      return value;
    },
    set(target, key, value) {
      if (target[INDEX] >= 0) target[INDEX] = ~target[INDEX];
      target[key] = value;
      return true;
    },
    has(target, key) {
      return key in target || (target[INDEX] !== undefined && key in columns);
    },
  };
  for (const trap of [
    "ownKeys",
    "getOwnPropertyDescriptor",
    "defineProperty",
    "deleteProperty",
    "preventExtensions",
  ]) {
    traps[trap] = (target, ...args) => Reflect[trap](complete(target), ...args);
  }

  function complete(target) {
    let index = target[INDEX];
    if (index === undefined) return target;
    delete target[INDEX];
    let own = null;
    if (index < 0) {
      index = ~index;
      own = { ...target };
      // The columns come first and in their order.
      for (const key in own) delete target[key];
    }
    for (let i = 0; i < names.length; ++i) target[names[i]] = batches[i].at(index);
    return own ? Object.assign(target, own) : target;
  }

  return (index) => new Proxy(new Target(index), traps);
}
