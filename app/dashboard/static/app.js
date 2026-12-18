"use strict";

/* Dashboard page. All data comes from the /api endpoints of this service.
 * Text from the catalogue is always inserted with textContent, never as HTML. */

const MAX_SELECTED = 200;
const MONITORING_REFRESH_MS = 10000;
const HIGH_LAG = 1000;
const MONTHS = ["янв", "фев", "мар", "апр", "май", "июн", "июл", "авг", "сен", "окт", "ноя", "дек"];
const WEEKDAYS = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"];
const STATE_LABELS = { ok: "работает", stuck: "завис", down: "не отвечает", unknown: "нет данных" };
const COLORS = {
  accent: "#0b7285",
  accentSoft: "rgba(11, 114, 133, 0.18)",
  orange: "#e8590c",
  grey: "#9aa7ad",
};

const $ = (selector, root = document) => root.querySelector(selector);
const numberFormat = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 2 });
const moneyFormat = new Intl.NumberFormat("ru-RU", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

const state = {
  seasonKind: "month",
  productsPage: 1,
  productsPageSize: 50,
  productsTotal: 0,
  productsSearch: "",
  analyticsToken: 0,
  productsToken: 0,
  charts: {},
  monitoringTimer: null,
};

function formatNumber(value) {
  return value === null || value === undefined ? "—" : numberFormat.format(value);
}

function formatMoney(value) {
  return value === null || value === undefined ? "—" : moneyFormat.format(value);
}

function formatDuration(seconds) {
  const total = Math.round(seconds);
  if (total < 60) return `${total} с`;
  if (total < 3600) return `${Math.floor(total / 60)} мин`;
  return `${Math.floor(total / 3600)} ч ${Math.floor((total % 3600) / 60)} мин`;
}

function formatPeriod(isoDate, granularity) {
  const [year, month, day] = isoDate.split("-");
  if (granularity === "month") return `${month}.${year}`;
  if (granularity === "week") return `нед. ${day}.${month}`;
  return `${day}.${month}.${year}`;
}

function formatDateTime(iso) {
  const date = new Date(iso);
  return Number.isNaN(date.getTime()) ? "" : date.toLocaleString("ru-RU", { dateStyle: "short", timeStyle: "short" });
}

/** Turn the body of a failed response into one readable sentence. */
async function describeFailure(response) {
  try {
    const body = await response.json();
    if (typeof body.detail === "string") return body.detail;
    if (Array.isArray(body.detail)) {
      return body.detail.map((item) => (item.field ? `${item.field}: ${item.message}` : item.message)).join("; ");
    }
  } catch (error) {
    /* The body was not JSON; the status line below is enough. */
  }
  return `Ошибка ${response.status}`;
}

async function getJson(path, params) {
  const query = params && params.toString() ? `?${params}` : "";
  const response = await fetch(`${path}${query}`, { headers: { Accept: "application/json" } });
  if (!response.ok) throw new Error(await describeFailure(response));
  return response.json();
}

function el(tag, options = {}, children = []) {
  const node = document.createElement(tag);
  if (options.className) node.className = options.className;
  if (options.text !== undefined) node.textContent = options.text;
  if (options.title) node.title = options.title;
  for (const child of children) node.append(child);
  return node;
}

/* ---------- filters ---------- */

function selectedValues(select) {
  return Array.from(select.selectedOptions, (option) => option.value);
}

function splitArticles(text) {
  return text.split(/[\n,;]+/).map((item) => item.trim()).filter(Boolean);
}

/** Read the filter form into query parameters; throws a readable error if it is invalid. */
function readFilters() {
  const form = $("#filters");
  const data = new FormData(form);
  const params = new URLSearchParams();
  for (const name of ["date_from", "date_to", "price_min", "price_max"]) {
    const value = String(data.get(name) || "").trim();
    if (value) params.set(name, value);
  }
  params.set("granularity", String(data.get("granularity") || "day"));
  const lists = {
    article: splitArticles(String(data.get("article") || "")),
    brand: selectedValues(form.elements.brand),
    category: selectedValues(form.elements.category),
  };
  for (const [name, values] of Object.entries(lists)) {
    if (values.length > MAX_SELECTED) {
      throw new Error(`Выбрано больше ${MAX_SELECTED} значений в фильтре «${name}»`);
    }
    for (const value of values) params.append(name, value);
  }
  if (form.elements.in_stock_only.checked) params.set("in_stock_only", "true");
  if (form.elements.include_hidden.checked) params.set("include_hidden", "true");
  return params;
}

function fillSelect(select, values) {
  select.replaceChildren(...values.map((value) => {
    const option = el("option", { text: value });
    option.value = value;
    return option;
  }));
}

async function loadFilterOptions() {
  const options = await getJson("/api/filters");
  const form = $("#filters");
  fillSelect(form.elements.brand, options.brands);
  fillSelect(form.elements.category, options.categories);
  if (options.price_min !== null) form.elements.price_min.placeholder = formatMoney(options.price_min);
  if (options.price_max !== null) form.elements.price_max.placeholder = formatMoney(options.price_max);
  if (options.first_observed && options.last_observed) {
    for (const name of ["date_from", "date_to"]) {
      form.elements[name].min = options.first_observed.slice(0, 10);
      form.elements[name].max = options.last_observed.slice(0, 10);
    }
  }
  $("#sum-products").textContent = formatNumber(options.products_count);
  if (options.first_observed) {
    $("#filters-hint").textContent = `История: ${formatDateTime(options.first_observed)} — ${formatDateTime(options.last_observed)}`;
  }
}

/* ---------- charts ---------- */

function showError(id, message) {
  const banner = $(id);
  banner.textContent = message || "";
  banner.hidden = !message;
}

function renderChart(key, config, hasData) {
  const canvas = $(`#chart-${key}`);
  const panel = canvas.closest(".chart");
  const box = canvas.closest(".chart__box");
  const empty = $(".chart__empty", panel);
  panel.classList.remove("is-loading");
  if (state.charts[key]) {
    state.charts[key].destroy();
    delete state.charts[key];
  }
  box.hidden = !hasData;
  empty.hidden = hasData;
  if (!hasData) return;
  if (typeof Chart === "undefined") {
    throw new Error("Библиотека графиков не загружена (нет файла vendor/chart.umd.js)");
  }
  state.charts[key] = new Chart(canvas, config);
}

const baseOptions = {
  responsive: true,
  maintainAspectRatio: false,
  animation: false,
  interaction: { mode: "index", intersect: false },
  plugins: { legend: { position: "bottom" } },
};

function axisTitle(text) {
  return { display: true, text };
}

function salesConfig(series, granularity) {
  const labels = series.points.map((point) => formatPeriod(point.period, granularity));
  return {
    data: {
      labels,
      datasets: [
        { type: "bar", label: "Продано, шт.", data: series.points.map((p) => p.units_sold), backgroundColor: COLORS.accentSoft, borderColor: COLORS.accent, borderWidth: 1, yAxisID: "y" },
        { type: "line", label: "Выручка", data: series.points.map((p) => p.revenue), borderColor: COLORS.orange, backgroundColor: COLORS.orange, tension: 0.2, pointRadius: 2, yAxisID: "y1" },
      ],
    },
    options: {
      ...baseOptions,
      scales: {
        y: { beginAtZero: true, position: "left", title: axisTitle("шт.") },
        y1: { beginAtZero: true, position: "right", grid: { drawOnChartArea: false }, title: axisTitle("выручка") },
      },
    },
  };
}

function pricesConfig(series, granularity) {
  const labels = series.points.map((point) => formatPeriod(point.period, granularity));
  const line = (label, key, color, dashed) => ({
    label, data: series.points.map((p) => p[key]), borderColor: color, backgroundColor: color,
    borderDash: dashed ? [5, 4] : [], tension: 0.2, pointRadius: dashed ? 0 : 2, borderWidth: dashed ? 1 : 2,
  });
  return {
    type: "line",
    data: {
      labels,
      datasets: [
        line("Средняя цена", "avg_price", COLORS.accent, false),
        line("Минимум", "min_price", COLORS.grey, true),
        line("Максимум", "max_price", COLORS.orange, true),
      ],
    },
    options: { ...baseOptions, scales: { y: { title: axisTitle("цена") } } },
  };
}

function scatterConfig(scatter) {
  return {
    type: "scatter",
    data: {
      datasets: [{
        label: "Товары",
        data: scatter.points.map((p) => ({ x: p.avg_price, y: p.units_sold, article: p.article, name: p.name })),
        backgroundColor: COLORS.accent,
        pointRadius: 4,
      }],
    },
    options: {
      ...baseOptions,
      interaction: { mode: "nearest", intersect: true },
      plugins: {
        legend: { display: false },
        tooltip: {
          callbacks: {
            title: (items) => items.map((item) => `${item.raw.article} · ${item.raw.name}`),
            label: (item) => `цена ${formatMoney(item.raw.x)}, продано ${formatNumber(item.raw.y)} шт.`,
          },
        },
      },
      scales: { x: { title: axisTitle("средняя цена") }, y: { beginAtZero: true, title: axisTitle("продано, шт.") } },
    },
  };
}

function seasonConfig(season) {
  const names = season.kind === "month" ? MONTHS : WEEKDAYS;
  const offset = season.kind === "month" ? 1 : 0;
  return {
    data: {
      labels: season.buckets.map((bucket) => names[bucket.key - offset] || String(bucket.key)),
      datasets: [
        { type: "bar", label: "Продано, шт.", data: season.buckets.map((b) => b.units_sold), backgroundColor: COLORS.accentSoft, borderColor: COLORS.accent, borderWidth: 1, yAxisID: "y" },
        { type: "line", label: "Средняя цена", data: season.buckets.map((b) => b.avg_price), borderColor: COLORS.orange, backgroundColor: COLORS.orange, tension: 0.2, pointRadius: 2, yAxisID: "y1" },
      ],
    },
    options: {
      ...baseOptions,
      scales: {
        y: { beginAtZero: true, position: "left", title: axisTitle("шт.") },
        y1: { position: "right", grid: { drawOnChartArea: false }, title: axisTitle("цена") },
      },
    },
  };
}

/** Load every chart for the current filters; a stale answer never overwrites a newer one. */
async function loadAnalytics() {
  let params;
  try {
    params = readFilters();
  } catch (error) {
    showError("#analytics-error", error.message);
    return;
  }
  showError("#analytics-error", "");
  const token = ++state.analyticsToken;
  const granularity = params.get("granularity");
  document.querySelectorAll(".chart").forEach((panel) => panel.classList.add("is-loading"));
  const seasonParams = new URLSearchParams(params);
  seasonParams.set("kind", state.seasonKind);

  const jobs = [
    ["продажи", getJson("/api/sales", params), (data) => {
      $("#sum-units").textContent = formatNumber(data.total_units);
      $("#sum-revenue").textContent = formatMoney(data.total_revenue);
      renderChart("sales", salesConfig(data, granularity), data.points.length > 0);
    }],
    ["цены", getJson("/api/prices", params), (data) => renderChart("prices", pricesConfig(data, granularity), data.points.length > 0)],
    ["цена и продажи", getJson("/api/price-vs-sales", params), (data) => {
      $("#sum-correlation").textContent = data.correlation === null ? "—" : formatNumber(data.correlation);
      renderChart("scatter", scatterConfig(data), data.points.length > 0);
    }],
    ["сезонность", getJson("/api/seasonality", seasonParams), (data) => renderChart("season", seasonConfig(data), data.buckets.length > 0)],
  ];
  const results = await Promise.allSettled(jobs.map(([, request]) => request));
  if (token !== state.analyticsToken) return;

  const failures = [];
  results.forEach((result, index) => {
    const [label, , apply] = jobs[index];
    try {
      if (result.status === "rejected") throw result.reason;
      apply(result.value);
    } catch (error) {
      failures.push(`${label}: ${error.message}`);
      document.querySelectorAll(".chart").forEach((panel) => panel.classList.remove("is-loading"));
    }
  });
  if (failures.length) showError("#analytics-error", `Не удалось загрузить: ${failures.join(" · ")}`);
}

/* ---------- products ---------- */

function productRow(product) {
  const row = el("tr");
  const name = el("td", { text: product.name });
  if (product.hidden) name.append(el("span", { className: "tag", text: "скрыт" }));
  const pick = el("button", { className: "button button--small button--ghost", text: "В фильтр" });
  pick.type = "button";
  pick.addEventListener("click", () => {
    $("#filters").elements.article.value = product.article;
    loadAnalytics();
    window.scrollTo({ top: 0, behavior: "smooth" });
  });
  row.append(
    el("td", { text: product.article }),
    name,
    el("td", { text: product.brand }),
    el("td", { text: product.category }),
    el("td", { className: "num", text: formatMoney(product.price) }),
    el("td", { className: "num", text: formatNumber(product.amount) }),
    el("td", { text: formatDateTime(product.last_seen_at) }),
    el("td", {}, [pick]),
  );
  return row;
}

async function loadProducts() {
  const token = ++state.productsToken;
  const form = $("#filters");
  const params = new URLSearchParams({ page: state.productsPage, page_size: state.productsPageSize });
  if (state.productsSearch) params.set("search", state.productsSearch);
  const brands = selectedValues(form.elements.brand);
  const categories = selectedValues(form.elements.category);
  if (brands.length === 1) params.set("brand", brands[0]);
  if (categories.length === 1) params.set("category", categories[0]);
  try {
    const page = await getJson("/api/products", params);
    if (token !== state.productsToken) return;
    state.productsTotal = page.total;
    $("#products-table tbody").replaceChildren(...page.items.map(productRow));
    const pages = Math.max(1, Math.ceil(page.total / page.page_size));
    $("#products-page").textContent = `Страница ${page.page} из ${pages} · всего ${formatNumber(page.total)}`;
    $("#products-prev").disabled = page.page <= 1;
    $("#products-next").disabled = page.page >= pages;
  } catch (error) {
    if (token !== state.productsToken) return;
    $("#products-table tbody").replaceChildren();
    $("#products-page").textContent = `Не удалось загрузить товары: ${error.message}`;
  }
}

/* ---------- monitoring ---------- */

function serviceCard(service) {
  const meta = [];
  if (service.age_seconds !== null) meta.push(`сигнал ${formatDuration(service.age_seconds)} назад`);
  if (service.busy_seconds > 0) {
    meta.push(`занят ${formatDuration(service.busy_seconds)} (предел ${formatDuration(service.busy_limit_seconds)})`);
  }
  return el("div", { className: `service service--${service.state}` }, [
    el("div", { className: "service__name", text: service.service }),
    el("div", { className: "service__state", text: STATE_LABELS[service.state] || service.state }),
    el("div", { className: "service__meta", text: meta.join(" · ") || "сигналов ещё не было" }),
  ]);
}

function lagRow(group) {
  const topics = Object.entries(group.topics).map(([topic, lag]) => `${topic}: ${formatNumber(lag)}`).join(", ");
  const total = el("td", { className: "num" });
  if (group.error) {
    total.textContent = "ошибка";
    total.title = group.error;
  } else {
    total.textContent = formatNumber(group.total_lag);
    if (group.total_lag >= HIGH_LAG) total.classList.add("lag--high");
  }
  return el("tr", {}, [el("td", { text: group.group }), total, el("td", { text: group.error || topics || "—" })]);
}

async function loadMonitoring() {
  try {
    const report = await getJson("/api/monitoring");
    showError("#monitoring-error", "");
    $("#monitoring-listener").hidden = report.heartbeats_listening;
    $("#services").replaceChildren(...report.services.map(serviceCard));
    $("#lag-table tbody").replaceChildren(...report.lag.map(lagRow));
    $("#monitoring-updated").textContent = `обновлено ${new Date(report.generated_at * 1000).toLocaleTimeString("ru-RU")}`;
  } catch (error) {
    showError("#monitoring-error", `Не удалось получить состояние сервисов: ${error.message}`);
  }
}

function scheduleMonitoring(active) {
  clearInterval(state.monitoringTimer);
  state.monitoringTimer = null;
  if (!active) return;
  loadMonitoring();
  state.monitoringTimer = setInterval(() => {
    if (!document.hidden) loadMonitoring();
  }, MONITORING_REFRESH_MS);
}

/* ---------- wiring ---------- */

function showTab(name) {
  const monitoring = name === "monitoring";
  for (const tab of document.querySelectorAll(".tab")) {
    const active = tab.dataset.tab === (monitoring ? "monitoring" : "analytics");
    tab.classList.toggle("is-active", active);
    tab.setAttribute("aria-selected", String(active));
  }
  $("#view-analytics").hidden = monitoring;
  $("#view-monitoring").hidden = !monitoring;
  scheduleMonitoring(monitoring);
}

function init() {
  for (const tab of document.querySelectorAll(".tab")) {
    tab.addEventListener("click", () => {
      history.replaceState(null, "", tab.dataset.tab === "monitoring" ? "#monitoring" : "#");
      showTab(tab.dataset.tab);
    });
  }
  $("#filters").addEventListener("submit", (event) => {
    event.preventDefault();
    state.productsPage = 1;
    loadAnalytics();
    loadProducts();
  });
  $("#filters").addEventListener("reset", () => {
    // The form is cleared after this handler returns, so wait one tick.
    setTimeout(() => {
      state.productsPage = 1;
      loadAnalytics();
      loadProducts();
    }, 0);
  });
  for (const button of document.querySelectorAll(".segmented__item")) {
    button.addEventListener("click", () => {
      state.seasonKind = button.dataset.kind;
      document.querySelectorAll(".segmented__item").forEach((item) => item.classList.toggle("is-active", item === button));
      loadAnalytics();
    });
  }
  $("#products-search").addEventListener("submit", (event) => {
    event.preventDefault();
    state.productsSearch = String(new FormData(event.target).get("search") || "").trim();
    state.productsPage = 1;
    loadProducts();
  });
  $("#products-prev").addEventListener("click", () => {
    state.productsPage = Math.max(1, state.productsPage - 1);
    loadProducts();
  });
  $("#products-next").addEventListener("click", () => {
    state.productsPage += 1;
    loadProducts();
  });

  showTab(location.hash === "#monitoring" ? "monitoring" : "analytics");
  loadFilterOptions()
    .catch((error) => showError("#analytics-error", `Не удалось загрузить список фильтров: ${error.message}`))
    .finally(() => {
      loadAnalytics();
      loadProducts();
    });
}

document.addEventListener("DOMContentLoaded", init);
