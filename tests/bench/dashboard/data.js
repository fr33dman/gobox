// The page runs from disk. Both embedded and user-selected files use this parser.
const modes = {
    polling: "Polling",
    replication: "Replication",
    "write-only": "Write-only",
    "write-slot": "Write-slot",
};

// CPU usage comes from the PostgreSQL container. Database activity and I/O
// counters are cumulative session measurements and can include waits.
const databaseMetrics = {
    cores: {title: "Средняя загрузка CPU", unit: "ядра", read: row => row.mean_cpu_cores},
    cpu: {title: "Время CPU", unit: "с", read: row => row.cpu_seconds},
    cpuPerK: {title: "CPU на 1 000 событий", unit: "мс", read: row =>
        row.cpu_seconds == null ? null : row.cpu_seconds * 1e6 / row.events},
    p50: {title: "COMMIT p50", unit: "мс", read: row => row.commit_p50_ms},
    p95: {title: "COMMIT p95", unit: "мс", read: row => row.commit_p95_ms},
    commits: {title: "Зафиксированные транзакции", unit: "шт.", read: row => row.commits},
    updates: {title: "Обновлённые строки", unit: "шт.", read: row => row.rows_updated},
    inserts: {title: "Вставленные строки", unit: "шт.", read: row => row.rows_inserted},
    reads: {title: "Прочитанные блоки", unit: "шт.", read: row => row.blocks_read},
    hits: {title: "Попадания в буфер", unit: "шт.", read: row => row.blocks_hit},
    active: {title: "Активное время сеансов", unit: "мс", read: row => row.active_ms},
    readTime: {title: "Время чтения блоков", unit: "мс", read: row => row.read_ms},
    writeTime: {title: "Время записи блоков", unit: "мс", read: row => row.write_ms},
    retained: {title: "WAL, удерживаемый слотом", unit: "МБ", read: row =>
        row.slot_retained_bytes == null ? null : row.slot_retained_bytes / 1e6},
};

const metrics = {
    ...databaseMetrics,
    kafka: {title: "От COMMIT до Kafka", unit: "мс", read: row => row.kafka_p99_ms},
    commit: {title: "Время COMMIT", unit: "мс", read: row => row.commit_p99_ms},
    wal: {title: "WAL на 1 000 событий", unit: "МБ", read: row => row.wal_bytes / (1000 * row.events)},
    rate: {title: "Скорость записи", unit: "соб/с", read: row => row.actual_rate},
};

function records(csv) {
    const result = [];
    let row = [], field = "", quoted = false;
    for (let i = 0; i < csv.length; i++) {
        const char = csv[i];
        if (quoted) {
            if (char !== '"') field += char;
            else if (csv[i + 1] === '"') { field += '"'; i++; }
            else quoted = false;
        } else if (char === '"' && !field) {
            quoted = true;
        } else if (char === ",") {
            row.push(field);
            field = "";
        } else if (char === "\n" || char === "\r") {
            if (field || row.length) result.push([...row, field]);
            row = [];
            field = "";
        } else {
            field += char;
        }
    }

    if (quoted) throw Error("Незакрытая кавычка в CSV");
    if (field || row.length) result.push([...row, field]);
    return result;
}

function parseCSV(csv, base, extra = []) {
    const [header, ...rows] = records(csv.replace(/^\uFEFF/, ""));
    const fields = header?.length === base.length ? base : [...base, ...extra];
    if (header?.length !== fields.length || fields.some((key, i) => key !== header[i])) {
        throw Error("Ожидается summary.csv v1 или summary-v2.csv с исходным порядком столбцов");
    }
    if (!rows.length) throw Error("В CSV нет прогонов");

    const seen = new Set();
    return rows.map((values, index) => {
        const fail = reason => { throw Error("Запись " + (index + 1) + ". " + reason); };
        if (values.length !== fields.length) fail("Неверное число полей");

        const row = {number: index + 1};
        fields.forEach((key, i) => {
            const value = values[i];
            if (["mode", "status", "path"].includes(key)) {
                row[key] = value;
                return;
            }
            row[key] = value === "" ? null : Number(value);
            if (value !== "" && (!value.trim() || !Number.isFinite(row[key]) || row[key] < 0)) {
                fail("Неверное число в " + key);
            }
        });

        if (!Object.hasOwn(modes, row.mode)) fail("Неизвестный режим");
        if (!["ok", "underfed", "failed"].includes(row.status)) fail("Неизвестный статус");
        const identity = row.repeat + "/" + row.order;
        if (seen.has(identity)) fail("Повторяется пара repeat/order");
        seen.add(identity);

        const positive = ["repeat", "order", "rate", "batch", "events"];
        if (row.mode === "polling" || row.mode === "replication") positive.push("partitions");
        if (row.mode === "polling") positive.push("relay_batch");
        for (const key of positive) {
            if (!Number.isSafeInteger(row[key]) || row[key] <= 0) fail("Неверное поле " + key);
        }
        if (!Number.isSafeInteger(row.payload_bytes)) fail("Неверный размер сообщения");
        if (row.mode !== "polling" && (row.relay_batch !== null || row.poll_interval_ms !== null)) {
            fail("Настройки polling указаны для другого режима");
        }
        if (row.mode.startsWith("write-") &&
            [row.partitions, row.kafka_p99_ms, row.missing, row.duplicates].some(x => x !== null)) {
            fail("Метрики доставки указаны для режима записи");
        }
        if (row.status !== "failed") {
            for (const key of ["actual_rate", "commit_p99_ms", "wal_bytes"]) {
                if (row[key] === null) fail("Нет значения " + key);
            }
            if (row.partitions) {
                if (![row.duplicates, row.missing].every(Number.isSafeInteger) || row.missing > row.events) {
                    fail("Неверные счётчики доставки");
                }
                if (row.kafka_p99_ms === null && row.missing < row.events) fail("Нет значения kafka_p99_ms");
            }
        }
        return row;
    });
}

function median(values) {
    const sorted = [...values].sort((a, b) => a - b);
    const mid = Math.floor(sorted.length / 2);
    if (!sorted.length) return null;
    return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

function pollingSettings(row) {
    return row.relay_batch + " / " + (row.poll_interval_ms ?? "?") + " мс";
}

// One polling configuration is selected before grouping. Share each control
// across matching partition counts without duplicating it in the run totals.
function workloads(rows) {
    const byWorkload = new Map();
    for (const row of rows) {
        const key = [row.rate, row.batch, row.payload_bytes, row.events].join("/");
        if (!byWorkload.has(key)) byWorkload.set(key, []);
        byWorkload.get(key).push(row);
    }

    const groups = [];
    for (const [key, group] of byWorkload) {
        const splits = new Set(group.map(row => row.partitions).filter(Boolean));
        if (!splits.size) splits.add(null);
        for (const partitions of splits) {
            const runs = group.filter(row => !row.partitions || row.partitions === partitions);
            groups.push({key: key + "/" + partitions, config: group[0], partitions, runs, split: splits.size > 1});
        }
    }

    return groups.sort((a, b) =>
        a.config.rate - b.config.rate || a.config.batch - b.config.batch ||
        a.config.payload_bytes - b.config.payload_bytes || a.config.events - b.config.events ||
        a.partitions - b.partitions);
}

function summarize(group, metric, mode) {
    const runs = group.runs.filter(row => row.mode === mode);
    const values = runs.filter(row => row.status === "ok").map(metric.read).filter(Number.isFinite);
    return {mode, runs, values, value: median(values)};
}

if (typeof module !== "undefined") {
    module.exports = {parseCSV, workloads, metrics, summarize};
}
