// mongosh smoke test for mkdocumentd (task M5-14).
// Run: mongosh "$MONGODB_URI" --quiet --file conformance/mongosh/smoke.js
const uri = typeof process !== "undefined" && process.env && process.env.MONGODB_URI
  ? process.env.MONGODB_URI
  : "mongodb://127.0.0.1:27017/";

function assert(cond, msg) {
  if (!cond) throw new Error("assertion failed: " + msg);
}

const admin = db.getSiblingDB("admin");
const ping = admin.runCommand({ ping: 1 });
assert(ping.ok === 1, "ping");
const hello = admin.runCommand({ hello: 1 });
assert(hello.ok === 1 && hello.isWritablePrimary === true, "hello handshake");
const build = admin.runCommand({ buildInfo: 1 });
assert(!!build.version, "buildInfo");
const params = admin.runCommand({ getParameter: 1, featureCompatibilityVersion: 1, maxSessions: 1 });
assert(!!params.featureCompatibilityVersion && params.maxSessions !== undefined, "getParameter");
assert(admin.runCommand({ serverStatus: 1 }).ok === 1, "serverStatus");

const app = db.getSiblingDB("conformance_mongosh");
const coll = app.getCollection("orders");
coll.drop();
const docs = [];
for (let i = 0; i < 120; i++) {
  docs.push({ _id: i, sku: "SKU-" + String(i).padStart(4, "0"), status: "s" + (i % 5), total: i * 3 });
}
const ins = coll.insertMany(docs);
assert(ins.insertedIds && Object.keys(ins.insertedIds).length === 120, "insertMany");
const one = coll.findOne({ _id: 7 });
assert(one && one.sku === "SKU-0007" && one.total === 21, "findOne");
assert(coll.updateOne({ _id: 7 }, { $set: { status: "shipped" } }).modifiedCount === 1, "updateOne");
assert(coll.deleteOne({ _id: 8 }).deletedCount === 1, "deleteOne");
assert(coll.countDocuments({}) === 119, "count");

// Batched cursor across multiple getMore rounds.
const cur = coll.find({}).sort({ _id: 1 }).batchSize(50);
let count = 0;
let prev = -1;
while (cur.hasNext()) {
  const doc = cur.next();
  assert(doc._id > prev, "cursor sorted");
  prev = doc._id;
  count++;
}
assert(count === 119, "cursor count, got " + count);

const agg = coll.aggregate([
  { $group: { _id: "$status", n: { $sum: 1 }, total: { $sum: "$total" } } },
  { $sort: { _id: 1 } },
]).toArray();
let sumN = 0;
for (const row of agg) sumN += row.n;
assert(sumN === 119, "aggregate count, got " + sumN);

assert(coll.createIndex({ sku: 1 }, { name: "sku_1", unique: true }) === "sku_1", "createIndex");
assert(coll.getIndexes().some((ix) => ix.name === "sku_1"), "getIndexes");
let dupFailed = false;
try {
  coll.insertOne({ _id: 9999, sku: "SKU-0007", status: "dup" });
} catch (e) {
  dupFailed = true;
}
assert(dupFailed, "unique index rejects duplicate");
coll.dropIndex("sku_1");
coll.drop();
print("mongosh smoke: OK");
