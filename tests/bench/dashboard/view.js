const $ = id => document.getElementById(id);
const pageSize = 12;
const state = {metric: "kafka", selected: "", hidden: new Set(), page: 0, subset: false};
const formats = [0, 1, 2, 3, 4].map(maximumFractionDigits =>
    new Intl.NumberFormat("ru-RU", {maximumFractionDigits, useGrouping: true}));

function number(value, digits = 2) {
    return Number.isFinite(value) ? formats[digits].format(value) : "−";
}

function size(bytes) {
    return bytes && bytes % 1024 === 0 ? number(bytes / 1024) + " КиБ" : number(bytes) + " Б";
}

function options(id, entries) {
    $(id).replaceChildren(...entries.map(([value, label]) => new Option(label, value)));
}

function distinct(rows, key) {
    return [...new Set(rows.map(row => row[key]))].sort((a, b) => a - b);
}

function load(data) {
    const rows = parseCSV(data.csv, initial.fields, initial.databaseFields);
    const extended = Object.hasOwn(rows[0], "mean_cpu_cores");
    const dbOptions = Object.entries(databaseMetrics)
        .filter(([, metric]) => rows.some(row => Number.isFinite(metric.read(row))))
        .map(([key, metric]) => [key, metric.title + ", " + metric.unit]);
    const polling = [...new Set(rows.filter(row => row.mode === "polling").map(pollingSettings))];
    const available = Object.keys(modes).filter(mode => rows.some(row => row.mode === mode));
    const rates = distinct(rows, "rate").map(rate => [rate, number(rate) + " соб/с"]);
    const repeats = distinct(rows, "repeat").map(repeat => [repeat, "Повтор " + repeat]);

    state.data = data;
    state.rows = rows;
    state.metric = rows.some(row => row.kafka_p99_ms !== null) ? "kafka" : "commit";
    options("db-metric", dbOptions);
    $("version").textContent = extended ? "CSV v2" : "CSV v1";
    document.querySelector('[data-metric="postgres"]').hidden = !dbOptions.length;
    if (location.hash === "#postgres" && dbOptions.length) state.metric = $("db-metric").value;
    state.hidden.clear();
    state.selected = "";
    $("filename").textContent = data.name;
    $("error").hidden = true;
    $("status").value = "";
    options("rate", [["", "Все нагрузки"], ...rates]);
    options("repeat", [["", "Все повторы"], ...repeats]);
    options("mode", [["", "Все режимы"], ...available.map(mode => [mode, modes[mode]])]);
    options("settings", polling.map(label => [label, "Polling · " + label]));
    $("settings").hidden = polling.length < 2;
    if (polling.includes("500 / 25 мс")) $("settings").value = "500 / 25 мс";
    filter();
}

function filter() {
    state.filtered = state.rows.filter(row =>
        (!$("rate").value || row.rate === Number($("rate").value)) &&
        (!$("repeat").value || row.repeat === Number($("repeat").value)) &&
        (row.mode !== "polling" || pollingSettings(row) === $("settings").value));
    state.groups = workloads(state.filtered);
    state.subset = false;
    state.page = 0;

    const valid = state.filtered.filter(row => row.status === "ok");
    const delivery = valid.filter(row => row.missing !== null);
    const issues = state.filtered.length - valid.length;
    $("success").innerHTML = number(valid.length) + " <small>/ " + number(state.filtered.length) + "</small>";
    $("issues").hidden = !issues;
    $("issues").textContent = "⚠ " + number(issues);
    $("issues").title = "Показать ошибки и недогруз";
    $("scope").textContent = "Профилей " + state.groups.length + " · Повторов " + distinct(state.filtered, "repeat").length;
    const sum = key => delivery.length ? delivery.reduce((total, row) => total + row[key], 0) : null;
    $("delivered").textContent = delivery.length ? number(sum("events") - sum("missing")) : "−";
    for (const key of ["duplicates", "missing"]) {
        $(key).textContent = number(sum(key));
        $(key).classList.toggle("alert", sum(key) > 0);
    }

    drawChart();
    drawTable();
}

function scale(max) {
    const rough = (max || 1) / 5;
    const base = 10 ** Math.floor(Math.log10(rough));
    const step = [1, 2, 2.5, 5, 10].find(x => x * base >= rough) * base;
    return {step, count: Math.ceil((max || 1) / step)};
}

function modeLabel(mode) {
    return '<span class="mode ' + mode + '">' + modes[mode] + '</span>';
}

function columns(group, index, max) {
    const row = group.config;
    const button = document.createElement("button");
    button.className = "group";
    const bars = group.series.map(({mode, value}) => {
        const height = 100 * (value ?? 0) / max;
        const label = number(value, state.metric === "commit" ? 3 : 2);
        const text = (state.visible.length > 2 && state.groups.length > 2) || label.length > 6 ? "" : label;
        return '<span class="bar ' + mode + (value === null ? ' absent' : '') +
            '" style="height:' + height + '%"><b>' + text + '</b></span>';
    });

    const label = number(row.rate) + " соб/с" + (group.split ? " · P" + group.partitions : "");
    const params = number(row.batch) + " / транз. · " + size(row.payload_bytes);
    const samples = group.series.map(s => modes[s.mode] + " · " + number(s.value, 4) +
        " " + state.unit + " (" + s.values.map(x => number(x, 4)).join(", ") + ")");
    button.title = [label, params, "Партиций " + number(group.partitions), ...samples].join("\n");
    button.setAttribute("aria-label", button.title);
    button.innerHTML = '<span class="bars">' + bars.join("") + '</span><span class="label">' +
        label + '<small>' + params + '</small></span>';
    button.onclick = () => selectProfile(index);
    return button;
}

function drawChart() {
    const metric = metrics[state.metric];
    const available = Object.keys(modes).filter(mode =>
        state.filtered.some(row => row.mode === mode) &&
        (state.metric !== "kafka" || ["polling", "replication"].includes(mode)));
    if (available.every(mode => state.hidden.has(mode))) state.hidden.clear();
    state.visible = available.filter(mode => !state.hidden.has(mode));
    state.unit = metric.unit;
    const database = Object.hasOwn(databaseMetrics, state.metric);
    $("db-metric").hidden = !database;
    $("title").hidden = database;
    $("title").innerHTML = metric.title + '<span>, ' + metric.unit + '</span>';
    $("caption").textContent = "Медиана по успешным прогонам";
    for (const button of $("metrics").children) {
        button.setAttribute("aria-pressed", button.dataset.metric === (database ? "postgres" : state.metric));
    }

    $("legend").replaceChildren(...available.map(mode => {
        const button = document.createElement("button");
        button.innerHTML = modeLabel(mode);
        button.setAttribute("aria-pressed", !state.hidden.has(mode));
        button.onclick = () => {
            if (state.hidden.has(mode)) state.hidden.delete(mode);
            else if (state.visible.length > 1) state.hidden.add(mode);
            drawChart();
        };
        return button;
    }));

    const values = [];
    for (const group of state.groups) {
        group.series = state.visible.map(mode => summarize(group, metric, mode));
        values.push(...group.series.map(s => s.value).filter(Number.isFinite));
    }
    const {step, count} = scale(Math.max(0, ...values));
    const top = count * step;
    const ticks = Array.from({length: count + 1}, (_, i) =>
        '<div class="tick" style="bottom:' + i * 100 / count + '%"><span>' + number(i * step, 4) + '</span></div>');
    $("axis").innerHTML = ticks.join("");
    $("plot").style.setProperty("--axis-width", Math.max(38, number(top, 4).length * 8 + 13) + "px");
    $("plot").style.minWidth = (state.groups.length * 118) + "px";
    $("groups").replaceChildren(...state.groups.map((group, index) => columns(group, index, top)));
    if (!values.length) $("caption").textContent = "Нет успешных измерений этой метрики";

    const selected = state.groups.findIndex(group => group.key === state.selected);
    selectProfile(Math.max(0, selected));
}

function baselineComparison(series) {
    const baseline = series.find(s => s.mode === "write-only")?.value;
    const delivery = series.filter(s => ["polling", "replication"].includes(s.mode) && s.value != null);
    if (baseline == null || !delivery.length) return "Выберите Write-only и режим доставки для сравнения.";

    const deltas = delivery.map(({mode, value}) => {
        const diff = value - baseline;
        const sign = diff > 0 ? "+" : "";
        const change = baseline ? number(100 * diff / baseline, 1) + "%" : number(diff, 4) + " " + state.unit;
        return '<div class="delta">' + modes[mode] + '<strong>' + sign + change + '</strong></div>';
    });

    return "Изменение относительно Write-only" + deltas.join("");
}

function comparison(group) {
    if (state.metric === "retained") {
        return "Удерживаемый WAL на конец записи измеряется только для Write-slot и Replication.";
    }
    if (Object.hasOwn(databaseMetrics, state.metric) || state.metric === "commit") {
        return baselineComparison(group.series);
    }
    const polling = group.series.find(s => s.mode === "polling")?.value;
    const replication = group.series.find(s => s.mode === "replication")?.value;
    if (polling == null || replication == null) return "Для сравнения нужны измерения обоих режимов доставки.";
    const delta = polling - replication;
    if (!delta) return "Медианы Polling и Replication совпадают.";
    const smaller = delta > 0 ? "Replication" : "Polling";
    const gap = "<strong>" + number(Math.abs(delta), 4) + " " + state.unit + "</strong>";
    if (state.metric === "wal") return smaller + " создаёт на " + gap + " меньше WAL на 1 000 событий.";
    if (state.metric === "rate") return "Скорость записи у " + smaller + " ниже на " + gap + ".";
    return "У " + smaller + " задержка p99 ниже на " + gap + ".";
}

function databaseTable(group) {
    const show = group && Object.hasOwn(group.config, "mean_cpu_cores") &&
        (Object.hasOwn(databaseMetrics, state.metric) || ["commit", "wal"].includes(state.metric));
    $("database").hidden = !show;
    if (!show) return;

    $("db-profile").textContent = "· " + $("profile").textContent;
    const columns = [metrics.cores, metrics.cpu, metrics.p50, metrics.p95, metrics.commit,
        metrics.updates, {read: row => row.wal_bytes / 1e6}];
    $("db-rows").innerHTML = state.visible.map(mode => {
        const cells = columns.map(metric => {
            const {value} = summarize(group, metric, mode);
            return "<td>" + number(value, 4) + "</td>";
        });
        return "<tr><td>" + modeLabel(mode) + "</td>" + cells.join("") + "</tr>";
    }).join("");
}

function selectProfile(index) {
    const group = state.groups[index];
    state.index = index;
    $("prev").disabled = index <= 0;
    $("next").disabled = index >= state.groups.length - 1;
    $("inspect").disabled = !group;
    if (!group) {
        databaseTable(null);
        $("profile").textContent = "Нет профилей";
        for (const id of ["config", "values", "samples", "unit", "comparison"]) $(id).replaceChildren();
        return;
    }

    state.selected = group.key;
    const buttons = [...$("groups").children];
    buttons.forEach((button, i) => button.setAttribute("aria-pressed", i === index));
    const rect = buttons[index].getBoundingClientRect();
    const viewport = $("scroll").getBoundingClientRect();
    if (rect.left < viewport.left || rect.right > viewport.right + 1) {
        $("scroll").scrollLeft = buttons[index].offsetLeft;
    }

    const row = group.config;
    $("profile").textContent = "Профиль " + String(index + 1).padStart(2, "0");
    databaseTable(group);
    const config = [
        ["Нагрузка", number(row.rate) + " соб/с"],
        ["Событий в транзакции", number(row.batch)],
        ["Размер сообщения", size(row.payload_bytes)],
        ["Партиций Kafka", number(group.partitions)],
        ["Событий за прогон", number(row.events)],
    ];
    const poll = group.runs.find(r => r.mode === "polling");
    if (poll) config.push(["Polling · пачка / интервал", pollingSettings(poll)]);
    $("config").innerHTML = config.map(([label, value]) => "<dt>" + label + "</dt><dd>" + value + "</dd>").join("");
    $("comparison").innerHTML = comparison(group);
    $("samples").textContent = "Повторы · " + state.unit;
    $("unit").textContent = "Медиана";
    $("values").innerHTML = group.series.map(({mode, runs, value}) => {
        const results = runs.sort((a, b) => a.repeat - b.repeat).map(run => {
            if (run.status !== "ok") return '<span class="alert">' + statusName[run.status] + '</span>';
            return number(metrics[state.metric].read(run), 4);
        });
        return '<div class="sample">' + modeLabel(mode) + '<small>' + results.join(" · ") +
            '</small><b>' + number(value, 4) + '</b></div>';
    }).join("");
    if (state.subset) resetTable();
}

const statusName = {ok: "Успешно", underfed: "Недогруз", failed: "Ошибка"};

function runRow(row) {
    const tr = document.createElement("tr");
    tr.dataset.index = row.number;
    const cells = [
        row.number, modeLabel(row.mode), row.repeat, number(row.rate), number(row.batch), size(row.payload_bytes),
        number(row.actual_rate), number(row.commit_p99_ms, 4), number(row.kafka_p99_ms, 4),
        row.wal_bytes === null ? "−" : number(row.wal_bytes / 1e6, 3),
        '<span class="badge ' + row.status + '">' + statusName[row.status] + '</span>',
        '<button aria-label="Подробности прогона ' + row.number + '" aria-expanded="false">⌄</button>',
    ];
    tr.innerHTML = cells.map(value => "<td>" + value + "</td>").join("");
    const button = tr.querySelector("button");
    tr.onclick = () => {
        const expanded = button.getAttribute("aria-expanded") === "true";
        button.setAttribute("aria-expanded", !expanded);
        button.textContent = expanded ? "⌄" : "⌃";
        if (expanded) {
            tr.nextElementSibling.remove();
            return;
        }

        const details = document.createElement("tr");
        const td = details.insertCell();
        td.className = "extra";
        td.colSpan = cells.length;
        td.textContent = [
            "Порядок " + row.order, "Событий " + number(row.events), "Партиций " + number(row.partitions),
            "Пачка " + number(row.relay_batch), "Интервал " + number(row.poll_interval_ms) + " мс",
            "Дубликатов " + number(row.duplicates), "Пропусков " + number(row.missing),
        ].join("  ·  ");
        if (Object.hasOwn(row, "mean_cpu_cores") && row.status !== "failed") {
            const stats = document.createElement("div");
            stats.textContent = Object.values(databaseMetrics)
                .filter(metric => Number.isFinite(metric.read(row)))
                .map(metric => metric.title + " " + number(metric.read(row), 4) + " " + metric.unit)
                .join("  ·  ");
            td.append(stats);
        }

        const path = document.createElement("code");
        path.textContent = row.path;
        td.append(path);
        tr.after(details);
    };
    return tr;
}

function drawTable() {
    const status = $("status").value;
    const mode = $("mode").value;
    const source = state.subset ? state.groups[state.index].runs : state.filtered;
    const rows = source.filter(row => (!mode || row.mode === mode) &&
        (status === "issues" ? row.status !== "ok" : !status || row.status === status));

    const start = state.page * pageSize;
    const end = Math.min(start + pageSize, rows.length);
    $("count").textContent = rows.length;
    $("body").replaceChildren(...rows.slice(start, end).map(runRow));
    $("subset").hidden = !state.subset;
    $("subset").textContent = $("profile").textContent + " ×";
    $("page").textContent = rows.length ? (start + 1) + " … " + end + " из " + rows.length : "Нет подходящих прогонов";
    $("back").disabled = !start;
    $("forward").disabled = end >= rows.length;
}

function resetTable() {
    state.page = 0;
    drawTable();
}

function showRuns(subset) {
    state.subset = subset;
    $("mode").value = "";
    $("status").value = subset ? "" : "issues";
    resetTable();
    $("runs").scrollIntoView({block: "start"});
}

function showError(error) {
    $("error").textContent = error.message;
    $("error").hidden = false;
}

for (const id of ["rate", "repeat", "settings"]) $(id).onchange = filter;
for (const id of ["mode", "status"]) $(id).onchange = resetTable;
for (const button of $("metrics").children) {
    button.onclick = () => {
        state.metric = button.dataset.metric === "postgres" ? $("db-metric").value : button.dataset.metric;
        state.hidden.clear();
        drawChart();
    };
}
$("db-metric").onchange = () => {
    state.metric = $("db-metric").value;
    drawChart();
};
$("prev").onclick = () => selectProfile(state.index - 1);
$("next").onclick = () => selectProfile(state.index + 1);
$("issues").onclick = () => showRuns(false);
$("inspect").onclick = () => showRuns(true);
$("subset").onclick = () => { state.subset = false; resetTable(); };
$("back").onclick = () => { state.page--; drawTable(); };
$("forward").onclick = () => { state.page++; drawTable(); };
$("open").onclick = () => $("file").click();
$("file").onchange = async event => {
    const file = event.target.files[0];
    if (!file) return;
    event.target.value = "";
    try {
        load({name: file.name, csv: await file.text()});
    } catch (error) {
        showError(error);
    }
};
$("download").onclick = () => {
    const link = document.createElement("a");
    link.href = URL.createObjectURL(new Blob([state.data.csv], {type: "text/csv;charset=utf-8"}));
    link.download = Object.hasOwn(state.rows[0], "mean_cpu_cores") ? "summary-v2.csv" : "summary.csv";
    link.click();
    setTimeout(() => URL.revokeObjectURL(link.href), 1000);
};

const initial = JSON.parse($("dataset").textContent);
try {
    load(initial);
} catch (error) {
    showError(error);
}
