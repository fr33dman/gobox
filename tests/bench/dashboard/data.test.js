const assert = require("node:assert/strict");
const test = require("node:test");
const {parseCSV, workloads, metrics, summarize} = require("./data.js");

const header = "repeat,order,rate,batch,payload_bytes,partitions,mode,relay_batch,poll_interval_ms,events," +
    "status,path,actual_rate,commit_p99_ms,kafka_p99_ms,duplicates,missing,wal_bytes";
const fields = header.split(",");
const control = "1,1,1000,1,256,,write-only,,,60000,ok,write-only.json,1000,0.4,,,,48000000";
const polling = "1,2,1000,1,256,4,polling,500,25,60000,ok,polling.json,1000,0.3,27,0,0,90000000";

test("empty fields and quoted paths survive CSV import", () => {
    const path = 'folder, "one"\nsecond line';
    const csv = "\uFEFF" + header + "\r\n" + control.replace("write-only.json", '"folder, ""one""\nsecond line"') + "\r\n";
    const [row] = parseCSV(csv, fields);
    assert.equal(row.path, path);
    assert.equal(row.kafka_p99_ms, null);
    assert.equal(row.duplicates, null);
    assert.equal(metrics.wal.read(row), 0.8);
});

test("only successful samples contribute, including a measured zero", () => {
    const csv = [
        header, polling,
        "2,2,1000,1,256,4,polling,500,25,60000,failed,bench.log,,,,,,",
        "3,2,1000,1,256,4,polling,500,25,60000,ok,polling.json,1000,1.5,0,0,0,90000000",
        "4,2,1000,1,256,4,polling,500,25,60000,underfed,polling.json,500,1.5,99,0,0,90000000",
    ].join("\n");
    const [group] = workloads(parseCSV(csv, fields));
    const stats = summarize(group, metrics.kafka, "polling");
    assert.equal(stats.runs.length, 4);
    assert.equal(stats.value, 13.5);
    assert.equal(summarize(group, metrics.kafka, "replication").value, null);
});

test("partition variants share one write control but remain separate", () => {
    const variant = polling.replace("1,2,", "1,3,").replace("256,4,", "256,16,");
    const rows = parseCSV([header, control, polling, variant].join("\n"), fields);
    const groups = workloads(rows);
    assert.deepEqual(groups.map(group => group.partitions), [4, 16]);
    assert.deepEqual(groups.map(group => group.runs.length), [2, 2]);
    assert.equal(rows.length, 3);
});

test("bad schemas, duplicates and missing measurements fail visibly", () => {
    for (const data of ["rate\n1000", header, header + "\n" + control + "\n" + control,
        header + "\n" + polling.replace(",27,", ",,"), header + "\n" + polling.replace(",27,", ",NaN,")]) {
        assert.throws(() => parseCSV(data, fields));
    }
});

test("v2 distinguishes absent CPU and retained WAL from measured zeros", () => {
    const extra = ["commit_p50_ms", "commit_p95_ms", "cpu_seconds", "mean_cpu_cores", "slot_retained_bytes",
        "commits", "rows_inserted", "rows_updated", "blocks_read", "blocks_hit", "active_ms", "read_ms", "write_ms"];
    const csv = [
        header + "," + extra.join(","),
        control + ",0.1,0.25,,,,120043,60000,0,44,200,100,20,30",
        polling + ",0.2,0.27,15,0.25,,120640,60000,59409,48,100,180,5,0",
    ].join("\n");

    const [base, relay] = parseCSV(csv, fields, extra);
    assert.equal(metrics.cpuPerK.read(base), null);
    assert.equal(metrics.updates.read(base), 0);
    assert.equal(metrics.retained.read(relay), null);
    assert.equal(metrics.cpuPerK.read(relay), 250);
    assert.equal(metrics.cores.read(relay), 0.25);
    assert.equal(metrics.writeTime.read(relay), 0);
    assert.equal(parseCSV(header + "\n" + control, fields, extra).length, 1);
    assert.throws(() => parseCSV(csv.replace("15,0.25", "15,oops"), fields, extra));
});
