// Node.js driver smoke test for mkdocumentd (task M5-14).
//
// Setup: cd conformance/js && npm i mongodb
// Run:   MONGODB_URI=mongodb://127.0.0.1:27017/ node conformance/js/smoke.js
//
// Covers: connect/handshake (hello/buildInfo/getParameter/serverStatus), CRUD,
// indexes (create/list/drop + unique enforcement), aggregation, batched cursor.
const { MongoClient } = require('mongodb');

function assert(cond, msg) {
  if (!cond) {
    throw new Error('assertion failed: ' + msg);
  }
}

async function main() {
  const uri = process.env.MONGODB_URI || 'mongodb://127.0.0.1:27017/';
  const dbName = process.env.MONGODB_DB || 'conformance_js';
  const client = new MongoClient(uri, { serverSelectionTimeoutMS: 8000 });
  await client.connect();
  try {
    const admin = client.db('admin');
    await admin.command({ ping: 1 });
    const hello = await admin.command({ hello: 1 });
    assert(hello.ok === 1 && hello.isWritablePrimary === true, 'hello handshake');
    const buildInfo = await admin.command({ buildInfo: 1 });
    assert(!!buildInfo.version, 'buildInfo.version');
    const params = await admin.command({ getParameter: 1, featureCompatibilityVersion: 1, maxSessions: 1 });
    assert(!!params.featureCompatibilityVersion && params.maxSessions !== undefined, 'getParameter keys');
    const status = await admin.command({ serverStatus: 1 });
    assert(status.ok === 1, 'serverStatus');

    const db = client.db(dbName);
    const coll = db.collection('orders');
    await coll.drop().catch(() => {});
    const docs = [];
    for (let i = 0; i < 120; i++) {
      docs.push({ _id: i, sku: `SKU-${String(i).padStart(4, '0')}`, status: `s${i % 5}`, total: i * 3 });
    }
    const ins = await coll.insertMany(docs);
    assert(ins.insertedCount === 120, 'insertMany count');
    const one = await coll.findOne({ _id: 7 });
    assert(one && one.sku === 'SKU-0007' && one.total === 21, 'findOne');
    const upd = await coll.updateOne({ _id: 7 }, { $set: { status: 'shipped' } });
    assert(upd.modifiedCount === 1, 'updateOne modified');
    const del = await coll.deleteOne({ _id: 8 });
    assert(del.deletedCount === 1, 'deleteOne deleted');
    const count = await coll.countDocuments({});
    assert(count === 119, 'count after mutations, got ' + count);

    // Batched cursor: batchSize 50 over 249 docs uses getMore.
    const cursor = coll.find({}).sort({ _id: 1 }).batchSize(50);
    const found = await cursor.toArray();
    assert(found.length === 119, 'cursor length, got ' + found.length);
    for (let i = 1; i < found.length; i++) {
      assert(found[i - 1]._id < found[i]._id, 'cursor sorted');
    }

    const agg = await coll.aggregate([
      { $group: { _id: '$status', n: { $sum: 1 }, total: { $sum: '$total' } } },
      { $sort: { _id: 1 } },
    ]).toArray();
    let sumN = 0;
    for (const row of agg) sumN += row.n;
    assert(sumN === 119, 'aggregate sum count, got ' + sumN);

    const idxName = await coll.createIndex({ sku: 1 }, { name: 'sku_1', unique: true });
    assert(idxName === 'sku_1', 'createIndex name');
    const idxs = await coll.indexes();
    assert(idxs.some((ix) => ix.name === 'sku_1'), 'listIndexes contains sku_1');
    let dupFailed = false;
    try {
      await coll.insertOne({ _id: 9999, sku: 'SKU-0007', status: 'dup' });
    } catch (e) {
      dupFailed = true;
    }
    assert(dupFailed, 'unique index rejects duplicate sku');
    await coll.dropIndex('sku_1');
    await coll.drop();
    console.log('node driver smoke: OK');
  } finally {
    await client.close();
  }
}

main().catch((err) => {
  console.error('node driver smoke failed:', err);
  process.exit(1);
});
