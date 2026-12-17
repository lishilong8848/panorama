const BUILDINGS = ["A楼", "B楼", "C楼", "D楼", "E楼"];
const INSPECTION_FAMILIES = ["electrical_inspection_family", "hvac_inspection_family"];
const INSPECTION_BUILDINGS = ["D楼", "E楼"];
const SOURCE_FAMILIES = [
  ["handover_log_family", "交接班日志源文件"],
  ["handover_capacity_report_family", "交接班容量报表源文件"],
  ["electrical_inspection_family", "电气巡检源文件"],
  ["hvac_inspection_family", "暖通巡检源文件"],
  ["monthly_report_family", "全景平台月报源文件"],
  ["pue_confirmation_family", "PUE确认表源文件"],
  ["utility_feeder_deviation_family", "市电及馈线偏差（无市电进线）源文件"],
  ["top5_monthly_report_family", "TOP5月报源文件"],
  ["branch_power_family", "支路功率源文件"],
  ["branch_current_family", "支路电流源文件"],
  ["branch_switch_family", "支路开关源文件"],
  ["building_full_cabinet_power_family", "楼栋全机柜功率源文件"],
  ["air_conditioner_temperature_humidity_family", "空调温湿度源文件"],
  ["chiller_mode_switch_family", "制冷单元模式切换参数源文件"],
  ["alarm_event_family", "告警信息源文件"],
  ["alarm_rule_export_family", "告警规则导出文件"],
];
const SYSTEM_SCREENSHOT_TARGETS = [
  ["power_distribution", "供配电系统图"],
  ["hvac_a", "暖通系统图-A区"],
  ["hvac_b", "暖通系统图-B区"],
  ["fuel", "燃油系统图"],
  ["generator", "柴发系统图"],
  ["weak_current", "弱电系统图"],
];
const SOURCE_FILTERS = [
  { key: "all", label: "全部", families: SOURCE_FAMILIES.map(([key]) => key) },
  { key: "problem", label: "只看异常", families: SOURCE_FAMILIES.map(([key]) => key) },
  { key: "hourly", label: "当前小时", families: ["handover_log_family", "handover_capacity_report_family", ...INSPECTION_FAMILIES] },
  { key: "daily", label: "每日整日", families: ["branch_power_family", "branch_current_family", "branch_switch_family", "building_full_cabinet_power_family", "air_conditioner_temperature_humidity_family"] },
  { key: "monthly", label: "月报/TOP5", families: ["monthly_report_family", "top5_monthly_report_family", "alarm_rule_export_family"] },
  { key: "special", label: "告警/制冷", families: ["alarm_event_family", "chiller_mode_switch_family"] },
];
const DAILY_SOURCE_FAMILIES = new Set(["branch_power_family", "branch_current_family", "branch_switch_family", "building_full_cabinet_power_family", "air_conditioner_temperature_humidity_family"]);
const MONTHLY_SOURCE_FAMILIES = new Set(["monthly_report_family", "top5_monthly_report_family", "alarm_rule_export_family"]);
const HOURLY_SOURCE_FAMILIES = new Set(["handover_log_family", "handover_capacity_report_family", ...INSPECTION_FAMILIES]);
const SPECIAL_SOURCE_FAMILIES = new Set(["alarm_event_family", "chiller_mode_switch_family"]);
const RUNTIME_STATUS_REFRESH_MS = 5000;
const SLOW_STATUS_REFRESH_MS = 60000;

const state = {
  view: location.pathname.includes("/config") ? "config" : "status",
  health: {},
  config: null,
  summary: null,
  systemScreenshots: null,
  alarmRuleExport: null,
  selectedSourceFilter: "all",
  selectedBuilding: "",
  buildingDetail: null,
  buildingDetailLoading: false,
  tasks: [],
  logs: [],
  logOffset: 0,
  message: "",
  error: "",
  moduleErrors: {},
  lastLoadedAt: {
    health: 0,
    config: 0,
    runtime: 0,
    tasks: 0,
    screenshots: 0,
    logs: 0,
    buildingDetail: 0,
  },
  saving: false,
  busy: new Set(),
};

let refreshInFlight = false;
const ALARM_COLLECTION_PATH = "/api/console/alarm-collection";
const ALARM_COLLECTION_HEADERS = { "X-Alarm-Console": "1", "Content-Type": "application/json" };
const ALARM_COLLECTION_LABELS = {
  disabled: ["已关闭", "warning"],
  waiting_runtime: ["等待内网端启动", "info"],
  bridge_off: ["内网 HTTP 桥接未启用", "warning"],
  no_sites: ["尚未启用采集楼栋", "warning"],
  starting: ["等待首轮采集", "info"],
  ready: ["采集正常", "success"],
  partial: ["部分楼栋采集异常", "warning"],
  sample_error: ["采集失败，等待重试", "danger"],
  identity_error: ["采集身份初始化失败", "danger"],
  config_error: ["开关配置读取异常", "danger"],
  db_config_error: ["告警数据库配置异常", "danger"],
};
const alarmCollection = { data: null, error: "", saving: false, reading: false, generation: 0 };
const ALARM_DATABASE_PATH = `${ALARM_COLLECTION_PATH}/database`;
const ALARM_DATABASE_SOURCES = {
  local: "本机配置",
  existing: "沿用现有配置",
  unconfigured: "待配置",
  unreadable: "无法读取本机配置，请重新填写并保存密码",
};
const alarmDatabase = { data: null, busy: "", error: "", notice: "" };
const RUNTIME_STATUS_ERROR_PREFIX = "读取内网端状态失败";
const HEALTH_BOOTSTRAP_ERROR_PREFIX = "读取启动状态失败";

function text(value, fallback = "-") {
  const raw = value == null ? "" : String(value).trim();
  return raw || fallback;
}

function escapeHtml(value) {
  return text(value, "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function query(path, params = {}) {
  const url = new URL(path, window.location.origin);
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null && String(value) !== "") {
      url.searchParams.set(key, value);
    }
  });
  return url.pathname + url.search;
}

function todayText() {
  const now = new Date();
  const year = now.getFullYear();
  const month = String(now.getMonth() + 1).padStart(2, "0");
  const day = String(now.getDate()).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

function currentHourText() {
  return String(new Date().getHours()).padStart(2, "0");
}

function nowMs() {
  return Date.now();
}

function setModuleError(key, message) {
  state.moduleErrors = {
    ...(state.moduleErrors || {}),
    [key]: text(message, ""),
  };
}

function clearModuleError(key) {
  if (!state.moduleErrors || !state.moduleErrors[key]) return;
  const next = { ...state.moduleErrors };
  delete next[key];
  state.moduleErrors = next;
}

async function api(path, options = {}) {
  const { timeoutMs: requestedTimeoutMs, ...fetchOptions } = options;
  const timeoutMs = Number(requestedTimeoutMs || 10000);
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), timeoutMs);
  let response;
  try {
    response = await fetch(path, {
      headers: { "Content-Type": "application/json", ...(fetchOptions.headers || {}) },
      ...fetchOptions,
      signal: controller.signal,
    });
  } catch (error) {
    if (error && error.name === "AbortError") {
      throw new Error(`请求超时：${path}`);
    }
    throw error;
  } finally {
    window.clearTimeout(timer);
  }
  if (!response.ok) {
    let detail = "";
    try {
      const payload = await response.json();
      detail = payload.detail || payload.error || JSON.stringify(payload);
    } catch (_) {
      detail = await response.text();
    }
    throw new Error(detail || `HTTP ${response.status}`);
  }
  const contentType = response.headers.get("content-type") || "";
  return contentType.includes("application/json") ? response.json() : response.text();
}

async function fetchText(path, { timeoutMs = 5000 } = {}) {
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(path, { signal: controller.signal });
    if (!response.ok) return "";
    return await response.text();
  } catch (_) {
    return "";
  } finally {
    window.clearTimeout(timer);
  }
}

function setMessage(message, isError = false) {
  state.message = isError ? "" : text(message, "");
  state.error = isError ? text(message, "") : "";
  render();
}

async function loadHealth() {
  try {
    const payload = await api(`/api/health/bootstrap?_t=${Date.now()}`, { timeoutMs: 15000 });
    state.health = payload || {};
    state.lastLoadedAt.health = nowMs();
    clearModuleError("health");
    if (state.error.startsWith(HEALTH_BOOTSTRAP_ERROR_PREFIX)) {
      state.error = "";
    }
  } catch (error) {
    state.health = {};
    setModuleError("health", `${HEALTH_BOOTSTRAP_ERROR_PREFIX}：${error.message}`);
    if (!state.summary) state.error = `${HEALTH_BOOTSTRAP_ERROR_PREFIX}：${error.message}`;
  }
}

async function loadConfig() {
  try {
    state.config = await api(`/api/config?_t=${Date.now()}`);
    state.lastLoadedAt.config = nowMs();
    clearModuleError("config");
  } catch (error) {
    setModuleError("config", `读取配置失败：${error.message}`);
    if (state.view === "config") state.error = `读取配置失败：${error.message}`;
  }
}

async function loadRuntimeStatus() {
  try {
    const payload = await api(`/api/bridge/internal-runtime-status?_t=${Date.now()}`, { timeoutMs: 20000 });
    state.summary = payload.summary || null;
    state.lastLoadedAt.runtime = nowMs();
    clearModuleError("runtime");
    if (state.error.startsWith(RUNTIME_STATUS_ERROR_PREFIX)) {
      state.error = "";
    }
  } catch (error) {
    setModuleError("runtime", `${RUNTIME_STATUS_ERROR_PREFIX}：${error.message}`);
    if (!state.summary) {
      state.summary = null;
      state.error = `${RUNTIME_STATUS_ERROR_PREFIX}：${error.message}`;
    }
  }
}

async function loadTasks() {
  try {
    const payload = await api(`/api/bridge/tasks?limit=50&_t=${Date.now()}`);
    state.tasks = payload.tasks || payload.rows || payload.items || [];
    state.lastLoadedAt.tasks = nowMs();
    clearModuleError("tasks");
  } catch (_) {
    setModuleError("tasks", "读取共享任务失败");
  }
}

async function loadSystemScreenshots() {
  try {
    state.systemScreenshots = await api(query("/api/bridge/system-screenshots/files", {
      capture_date: todayText(),
      _t: Date.now(),
    }), { timeoutMs: 8000 });
    state.lastLoadedAt.screenshots = nowMs();
    clearModuleError("screenshots");
  } catch (error) {
    state.systemScreenshots = {
      ok: false,
      error: error.message,
      capture_date: todayText(),
      files: [],
    };
    setModuleError("screenshots", `读取系统截图状态失败：${error.message}`);
  }
}

async function loadAlarmRuleExportStatus() {
  try {
    state.alarmRuleExport = await api(query("/api/alarm-rule-export/status", {
      _t: Date.now(),
    }), { timeoutMs: 8000 });
    state.lastLoadedAt.alarmRuleExport = nowMs();
    clearModuleError("alarmRuleExport");
  } catch (error) {
    state.alarmRuleExport = {
      ok: false,
      error: error.message,
      period: "",
      records: [],
      by_building: {},
    };
    setModuleError("alarmRuleExport", `读取告警规则导出状态失败：${error.message}`);
  }
}

async function loadLogs() {
  try {
    const textPayload = await fetchText(`/api/logs/system?offset=${state.logOffset || 0}`, { timeoutMs: 4000 });
    if (!textPayload) return;
    const lines = textPayload.split(/\r?\n/).filter(Boolean);
    if (lines.length) {
      state.logs = [...state.logs, ...lines].slice(-160);
      state.logOffset += lines.length;
      state.lastLoadedAt.logs = nowMs();
      clearModuleError("logs");
    }
  } catch (_) {
    // 日志不是关键路径，失败时保持页面可用。
    setModuleError("logs", "读取系统日志失败");
  }
}

async function loadBuildingDetail(building, { silent = true } = {}) {
  const buildingText = text(building, "");
  if (!buildingText) {
    state.buildingDetail = null;
    state.selectedBuilding = "";
    return;
  }
  try {
    state.buildingDetailLoading = true;
    if (!silent) render();
    const code = String(buildingText).replace("楼", "").toLowerCase();
    const payload = await api(`/api/bridge/internal-runtime-status/buildings/${encodeURIComponent(code)}?_t=${Date.now()}`, { timeoutMs: 12000 });
    state.selectedBuilding = buildingText;
    state.buildingDetail = payload.status || null;
    state.lastLoadedAt.buildingDetail = nowMs();
    clearModuleError("buildingDetail");
  } catch (error) {
    setModuleError("buildingDetail", `读取${buildingText}详情失败：${error.message}`);
  } finally {
    state.buildingDetailLoading = false;
  }
}

function checkedAlarmCollection(data) {
  if (!data || typeof data.enabled !== "boolean" || !Object.hasOwn(ALARM_COLLECTION_LABELS, data.state)
      || !Array.isArray(data.scopes) || !Array.isArray(data.failed_scopes)) {
    throw new Error("告警采集状态返回不完整");
  }
  return data;
}

async function loadAlarmCollection() {
  if (alarmCollection.reading || alarmCollection.saving) return;
  const generation = alarmCollection.generation;
  alarmCollection.reading = true;
  updateAlarmCollectionPanel();
  try {
    const data = checkedAlarmCollection(await api(ALARM_COLLECTION_PATH, {
      headers: ALARM_COLLECTION_HEADERS,
      cache: "no-store",
      timeoutMs: 4000,
    }));
    if (generation !== alarmCollection.generation) return;
    alarmCollection.data = data;
    alarmCollection.error = "";
  } catch (error) {
    if (generation !== alarmCollection.generation) return;
    alarmCollection.data = null;
    alarmCollection.error = error.message || "读取告警采集状态失败";
  } finally {
    alarmCollection.reading = false;
    updateAlarmCollectionPanel();
  }
}

async function setAlarmCollection(enabled, pairDevice = false) {
  if (alarmCollection.saving || !alarmCollection.data) return;
  alarmCollection.saving = true;
  alarmCollection.generation += 1;
  alarmCollection.error = "";
  updateAlarmCollectionPanel();
  try {
    alarmCollection.data = checkedAlarmCollection(await api(ALARM_COLLECTION_PATH, {
      method: "PUT",
      headers: ALARM_COLLECTION_HEADERS,
      body: JSON.stringify(pairDevice ? { enabled, device_pairing: true } : { enabled }),
      timeoutMs: 7000,
    }));
  } catch (error) {
    alarmCollection.data = null;
    alarmCollection.error = error.message || "开关操作未确认，请重新读取状态";
  } finally {
    alarmCollection.saving = false;
    updateAlarmCollectionPanel();
  }
}

function alarmCollectionContent() {
  const { data, error, saving, reading } = alarmCollection;
  const [message, tone] = data
    ? ALARM_COLLECTION_LABELS[data.state]
    : [error ? "状态未确认" : "读取状态中", error ? "warning" : "info"];
  const time = data?.last_sample_at
    ? new Date(data.last_sample_at * 1000).toLocaleString("zh-CN", { hour12: false })
    : "";
  const legacyMode = data?.mode === "legacy" || data?.mode === "legacy_invalid";
  const action = data?.enabled ? "关闭告警采集" : "开启告警采集";
  return `
    <div class="panel-head">
      <div>
        <h2 id="alarm-collection-heading">灯塔告警采集</h2>
        <span class="pill ${statusClass(tone)}" role="status">${escapeHtml(message)}</span>
        ${data?.enabled && !["ready", "partial", "starting"].includes(data.state) ? '<span class="muted">开关已开启</span>' : ""}
      </div>
      <div class="action-bar">
        <button type="button" class="btn ${data?.enabled ? "btn-secondary" : "btn-primary"}"
                data-action="alarm-collection-toggle" ${!data || saving ? "disabled" : ""}>${saving ? "正在应用…" : action}</button>
        ${legacyMode ? `<button type="button" class="btn btn-ghost" data-action="alarm-collection-pair"
          ${saving ? "disabled" : ""}>改用设备配对</button>` : ""}
        ${error ? `<button type="button" class="btn btn-ghost" data-action="alarm-collection-reload"
          ${reading ? "disabled" : ""}>重新读取</button>` : ""}
      </div>
    </div>
    ${time ? `<p>最近采样 ${escapeHtml(time)} · ${escapeHtml(data.scopes.map(code => code === "110" ? "110站" : code + "楼").join("、"))}</p>` : ""}
    ${data?.failed_scopes.length ? `<p>采集异常楼栋 ${escapeHtml(data.failed_scopes.map(code => code === "110" ? "110站" : code + "楼").join("、"))}</p>` : ""}
    ${error ? `<p class="global-message global-message-danger" role="alert">${escapeHtml(shortLine(error, 86))}</p>` : ""}
  `;
}

function alarmCollectionPanel() {
  return `<section id="alarm-collection-panel" class="panel" aria-labelledby="alarm-collection-heading">${alarmCollectionContent()}</section>`;
}

function updateAlarmCollectionPanel() {
  const panel = document.getElementById("alarm-collection-panel");
  if (!panel) return;
  const html = alarmCollectionContent();
  if (panel.dataset.rendered === html) return;
  const focusAction = panel.contains(document.activeElement) ? document.activeElement.dataset.action : null;
  panel.dataset.rendered = html;
  panel.innerHTML = html;
  if (focusAction) {
    Array.from(panel.querySelectorAll("button")).find(button => button.dataset.action === focusAction && !button.disabled)
      ?.focus({ preventScroll: true });
  }
}

function alarmDatabasePanel() {
  return `
    <section id="alarm-database-panel" class="panel" aria-labelledby="alarm-database-heading">
      <div class="panel-head">
        <div>
          <h2 id="alarm-database-heading">告警数据库</h2>
          <p class="muted" data-db="status">正在读取告警数据库配置…</p>
        </div>
      </div>
      <p class="global-message global-message-danger" data-db="error" role="alert" hidden></p>
      <p class="global-message global-message-info" data-db="notice" role="status" hidden></p>
      <div data-db="retry" hidden>
        <button class="btn btn-secondary" type="button" data-action="alarm-database-reload">重新读取</button>
      </div>
      <div data-db="fields" hidden>
        <form id="alarm-database-form" class="config-form" autocomplete="off">
          <div class="inline-fields">
            <label><span>数据库账号</span><input name="user" autocomplete="username" maxlength="128" required></label>
            <label><span>数据库密码</span><input name="password" type="password" autocomplete="new-password" maxlength="512"></label>
            <label><span>数据库名称</span><input name="database" maxlength="64" required></label>
            <label><span>端口</span><input name="port" type="number" inputmode="numeric" min="1" max="65535" step="1" required></label>
            <label><span>字符集</span><input name="charset" maxlength="32" required></label>
          </div>
          <div class="action-bar"><button class="btn btn-primary" type="submit">保存数据库配置</button></div>
        </form>
      </div>
    </section>`;
}

function updateAlarmDatabasePanel({ fill = false } = {}) {
  const panel = document.getElementById("alarm-database-panel");
  if (!panel) return;
  const part = (name) => panel.querySelector(`[data-db="${name}"]`);
  const { data, busy, error, notice } = alarmDatabase;
  const scopes = data?.scopes.map((code) => code === "110" ? "110站" : code + "楼").join("、");
  part("status").textContent = data ? [
    ALARM_DATABASE_SOURCES[data.source],
    scopes ? `采集楼栋 ${scopes}` : "尚未启用采集楼栋",
  ].join(" · ") : busy === "read" ? "正在读取告警数据库配置…" : "配置未读取";
  part("error").hidden = !error;
  part("error").textContent = error;
  part("notice").hidden = !notice;
  part("notice").textContent = notice;
  part("retry").hidden = Boolean(data) || !error || Boolean(busy);
  part("fields").hidden = !data;
  if (!data) return;

  const form = panel.querySelector("form");
  const button = form.querySelector('button[type="submit"]');
  for (const control of form.elements) control.disabled = Boolean(busy);
  button.textContent = busy === "save" ? "正在保存…" : "保存数据库配置";
  form.elements.password.required = !data.password_saved;
  form.elements.password.placeholder = data.password_saved ? "已保存，留空保留现有密码" : "请输入数据库密码";
  if (fill) {
    for (const name of ["user", "database", "port", "charset"]) form.elements[name].value = data[name];
    form.elements.password.value = "";
  }
}

async function loadAlarmDatabase() {
  if (alarmDatabase.busy) return;
  alarmDatabase.busy = "read";
  alarmDatabase.error = "";
  alarmDatabase.notice = "";
  updateAlarmDatabasePanel();
  try {
    alarmDatabase.data = await api(ALARM_DATABASE_PATH, {
      headers: ALARM_COLLECTION_HEADERS, cache: "no-store", timeoutMs: 4000,
    });
  } catch (error) {
    alarmDatabase.data = null;
    alarmDatabase.error = error.message || "读取告警数据库配置失败";
  } finally {
    alarmDatabase.busy = "";
    updateAlarmDatabasePanel({ fill: true });
  }
}

async function saveAlarmDatabase(form) {
  if (alarmDatabase.busy || !alarmDatabase.data) return;
  const { user, password, database, port, charset } = form.elements;
  const payload = { user: user.value.trim(), database: database.value.trim(), port: Number(port.value), charset: charset.value.trim() };
  if (password.value) payload.password = password.value;
  alarmDatabase.busy = "save";
  alarmDatabase.error = "";
  alarmDatabase.notice = "";
  updateAlarmDatabasePanel();
  let saved = false;
  try {
    alarmDatabase.data = await api(ALARM_DATABASE_PATH, {
      method: "PUT", headers: ALARM_COLLECTION_HEADERS, cache: "no-store",
      body: JSON.stringify(payload), timeoutMs: 7000,
    });
    saved = true;
    alarmDatabase.notice = "数据库配置已保存，将在下一轮采集时使用。";
    void loadAlarmCollection();
  } catch (error) {
    alarmDatabase.error = error.message || "保存告警数据库配置失败，请重试";
  } finally {
    alarmDatabase.busy = "";
    updateAlarmDatabasePanel({ fill: saved });
  }
}

async function refreshAll({ silent = false, forceConfig = false, forceScreenshots = false, forceBuildingDetail = false } = {}) {
  void loadAlarmCollection();
  if (refreshInFlight) return;
  refreshInFlight = true;
  if (!silent) setMessage("正在刷新内网端状态...");
  try {
    const now = nowMs();
    const jobs = [loadHealth(), loadRuntimeStatus(), loadTasks(), loadLogs()];
    if (state.view === "config" || forceConfig || !state.config) {
      jobs.push(loadConfig());
    }
    if (forceScreenshots || !state.systemScreenshots || now - Number(state.lastLoadedAt.screenshots || 0) >= SLOW_STATUS_REFRESH_MS) {
      jobs.push(loadSystemScreenshots());
    }
    if (!state.alarmRuleExport || now - Number(state.lastLoadedAt.alarmRuleExport || 0) >= SLOW_STATUS_REFRESH_MS) {
      jobs.push(loadAlarmRuleExportStatus());
    }
    if (
      state.selectedBuilding
      && (forceBuildingDetail || !state.buildingDetail || now - Number(state.lastLoadedAt.buildingDetail || 0) >= SLOW_STATUS_REFRESH_MS)
    ) {
      jobs.push(loadBuildingDetail(state.selectedBuilding));
    }
    await Promise.allSettled(jobs);
    if (!silent) setMessage("状态已刷新");
    render();
  } finally {
    refreshInFlight = false;
  }
}

function statusClass(tone) {
  const normalized = text(tone, "neutral").toLowerCase();
  if (["success", "ready", "ok"].includes(normalized)) return "is-success";
  if (["danger", "failed", "error"].includes(normalized)) return "is-danger";
  if (["info", "running", "downloading"].includes(normalized)) return "is-info";
  return "is-warning";
}

function shortLine(value, maxLength = 30) {
  let raw = text(value, "");
  const match = raw.match(/^(缓存文件|文件|路径|错误|原因)：(.+)$/);
  if (match) {
    const fileName = match[2].split(/[\\/]/).filter(Boolean).pop() || match[2];
    raw = `${match[1]}：${fileName}`;
  }
  if (raw.length <= maxLength) return raw;
  return `${raw.slice(0, Math.max(8, maxLength - 1))}…`;
}

function summaryCards() {
  const summary = state.summary || {};
  const pool = summary.pool || {};
  const cache = summary.source_cache || {};
  const queue = summary.queue || {};
  const pending = summary.runtime_available === false && summary.reason_code === "snapshot_pending";
  const staleMessage = summary.snapshot_stale
    ? (summary.snapshot_updated_at ? `状态更新延迟，显示 ${summary.snapshot_updated_at} 的数据` : "状态正在准备，请稍候")
    : "";
  return `
    ${staleMessage ? `<p class="global-message" role="status">${escapeHtml(staleMessage)}</p>` : ""}
    <section class="card-grid">
      <div class="metric-card">
        <span>运行角色</span>
        <strong>内网端</strong>
        <small>${escapeHtml(summary.updated_at || state.health.started_at || "")}</small>
      </div>
      <div class="metric-card">
        <span>共享桥接</span>
        <strong>${pending ? "等待状态" : (summary.bridge_enabled ? "已启用" : "未启用")}</strong>
        <small>${escapeHtml(summary.last_error || summary.agent_status || "等待后端状态")}</small>
      </div>
      <div class="metric-card">
        <span>浏览器池</span>
        <strong>${pool.browser_ready ? "已就绪" : "准备中"}</strong>
        <small>${escapeHtml(pool.last_error || `活跃楼栋：${(pool.active_buildings || []).join("、") || "-"}`)}</small>
      </div>
      <div class="metric-card">
        <span>共享目录</span>
        <strong>${pending ? "等待状态" : (cache.enabled ? "已启用" : "未启用")}</strong>
        <small>${escapeHtml(cache.cache_root || "-")}</small>
      </div>
      <div class="metric-card">
        <span>任务队列</span>
        <strong>${Number(queue.task_count || 0)}</strong>
        <small>待内网：${Number(queue.pending_internal || 0)} / 异常：${Number(queue.problematic || 0)}</small>
      </div>
    </section>
  `;
}

function renderPageSlots() {
  const slots = ((state.summary || {}).pool || {}).page_slots || [];
  const byBuilding = Object.fromEntries(slots.map((slot) => [slot.building, slot]));
  return `
    <section class="panel">
      <div class="panel-head">
        <div>
          <h2>浏览器状态</h2>
          <p>内网端只负责打开和管理 A-E 楼下载页面。</p>
        </div>
      </div>
      <div class="building-grid">
        ${BUILDINGS.map((building) => {
          const slot = byBuilding[building] || { building };
          return `
            <article class="mini-card">
              <div class="row-between">
                <strong>${building}</strong>
                <span class="pill ${statusClass(slot.tone)}">${escapeHtml(slot.status_text || "等待中")}</span>
              </div>
              <p>${escapeHtml(slot.detail_text || "等待后端状态")}</p>
              <small>登录态：${escapeHtml(slot.login_text || slot.login_state || "-")}</small>
            </article>
          `;
        }).join("")}
      </div>
    </section>
  `;
}

function renderSourceFamily(key, fallbackTitle) {
  const cache = ((state.summary || {}).source_cache || {});
  const family = cache[key] || {};
  const rows = family.buildings || [];
  const rowByBuilding = Object.fromEntries(rows.map((row) => [row.building, row]));
  const familyBuildings = INSPECTION_FAMILIES.includes(key) ? INSPECTION_BUILDINGS : BUILDINGS;
  return `
    <section class="panel">
      <div class="panel-head">
        <div>
          <h2>${escapeHtml(family.title || fallbackTitle)}</h2>
          <p>${escapeHtml(family.status_text || "等待后端状态")}</p>
          <p class="muted">${(family.meta_lines || []).map(escapeHtml).join("　")}</p>
        </div>
      </div>
      <div class="source-list">
        ${familyBuildings.map((building) => {
          const row = rowByBuilding[building] || { building, source_family: key };
          const action = ((row.actions || {}).refresh || {});
          const busyKey = `${key}:${building}`;
          const disabled = state.busy.has(busyKey) || action.pending || action.allowed === false;
          return `
            <article class="source-row">
              <div>
                <div class="row-title">
                  <strong>${building}</strong>
                  <span class="pill ${statusClass(row.tone)}">${escapeHtml(row.status_text || "等待中")}</span>
                </div>
                <p>${escapeHtml(row.detail_text || "等待共享文件就绪")}</p>
                ${(row.meta_lines || []).map((line) => `<small>${escapeHtml(line)}</small>`).join("")}
              </div>
              <button
                class="btn btn-secondary"
                data-action="refresh-building"
                data-family="${escapeHtml(key)}"
                data-building="${escapeHtml(building)}"
                ${disabled ? "disabled" : ""}
                title="${escapeHtml(action.disabled_reason || "")}"
              >${state.busy.has(busyKey) ? "提交中..." : escapeHtml(action.label || "重新拉取")}</button>
            </article>
          `;
        }).join("")}
      </div>
    </section>
  `;
}

function latestAlarmRuleRecord(records) {
  const rows = Array.isArray(records) ? records.filter((item) => item && typeof item === "object") : [];
  const rank = { downloaded: 5, ready: 4, generating: 3, created: 2, missing: 1, failed: 0 };
  return rows.sort((a, b) => {
    const ar = rank[String(a.status || "").trim()] ?? -1;
    const br = rank[String(b.status || "").trim()] ?? -1;
    if (ar !== br) return br - ar;
    return String(b.downloaded_at || b.updated_at || b.created_at || "").localeCompare(String(a.downloaded_at || a.updated_at || a.created_at || ""));
  })[0] || null;
}

function alarmRuleRowStatus(record) {
  if (!record) {
    return { statusText: "未记录", tone: "warning", detail: "本月尚未发现导出文件", meta: [] };
  }
  const status = String(record.status || "").trim();
  const fileName = String(record.file_name || "").trim();
  const pathText = String(record.downloaded_path || "").trim();
  if (status === "downloaded") {
    return {
      statusText: "已下载",
      tone: "success",
      detail: fileName || "本月告警规则文件已下载",
      meta: [
        record.downloaded_at ? `下载时间：${record.downloaded_at}` : "",
        pathText ? `文件：${pathText}` : "",
      ].filter(Boolean),
    };
  }
  if (["created", "generating", "ready", "missing"].includes(status)) {
    const statusText = status === "ready" ? "可下载" : status === "missing" ? "等待页面记录" : "生成中";
    return {
      statusText,
      tone: "info",
      detail: fileName || "已有导出任务，等待生成或下载",
      meta: [record.operation_text || record.updated_at || record.created_at || ""].filter(Boolean),
    };
  }
  if (status === "failed") {
    return {
      statusText: "失败",
      tone: "danger",
      detail: record.error || record.message || fileName || "导出失败",
      meta: [record.updated_at || record.created_at || ""].filter(Boolean),
    };
  }
  return {
    statusText: status || "等待中",
    tone: "warning",
    detail: fileName || record.message || "等待告警规则导出状态",
    meta: [record.updated_at || record.created_at || ""].filter(Boolean),
  };
}

function buildAlarmRuleExportFamily() {
  const payload = state.alarmRuleExport || {};
  const byBuilding = payload.by_building && typeof payload.by_building === "object" ? payload.by_building : {};
  const downloadedCount = Number(payload.downloaded_count || 0);
  const pendingCount = Number(payload.pending_count || 0);
  const running = payload.running === true;
  const rows = BUILDINGS.map((building) => {
    const record = latestAlarmRuleRecord(byBuilding[building] || []);
    const status = alarmRuleRowStatus(record);
    const busyKey = `alarm_rule_export_family:${building}`;
    return {
      building,
      source_family: "alarm_rule_export_family",
      status_text: status.statusText,
      tone: status.tone,
      ready: status.statusText === "已下载",
      detail_text: status.detail,
      meta_lines: status.meta,
      actions: {
        refresh: {
          label: state.busy.has(busyKey) ? "提交中" : "检查/续跑",
          allowed: !running,
          pending: running,
          disabled_reason: running ? "告警规则导出正在运行" : "",
          action: "run-alarm-rule-export",
        },
      },
    };
  });
  const failedCount = rows.filter((row) => row.tone === "danger").length;
  const missingCount = rows.filter((row) => row.status_text === "未记录").length;
  const familyTone = payload.error ? "danger" : downloadedCount >= BUILDINGS.length ? "success" : running ? "info" : failedCount ? "danger" : "warning";
  const statusText = payload.error
    ? "读取失败"
    : downloadedCount >= BUILDINGS.length
      ? "本月已齐全"
      : running
        ? "导出运行中"
        : `已下载 ${downloadedCount}/${BUILDINGS.length}`;
  return {
    title: "告警规则导出文件",
    status_text: statusText,
    tone: familyTone,
    current_bucket: payload.period || "",
    buildings: rows,
    meta_lines: [
      payload.period ? `月份：${payload.period}` : "",
      pendingCount ? `待完成：${pendingCount}` : "",
      missingCount ? `未记录楼栋：${missingCount}` : "",
      payload.error ? `错误：${payload.error}` : "",
    ].filter(Boolean),
  };
}

function sourceCacheForDisplay() {
  const cache = { ...(((state.summary || {}).source_cache || {})) };
  cache.alarm_rule_export_family = buildAlarmRuleExportFamily();
  if (state.config?.features?.inspection_data?.enabled !== true) {
    for (const key of INSPECTION_FAMILIES) {
      const family = cache[key] || {};
      cache[key] = {
        ...family, status_text: "未启用", tone: "neutral",
        buildings: INSPECTION_BUILDINGS.map((building) => ({
          ...(family.buildings || []).find((row) => row.building === building),
          building, status_text: "未启用", tone: "neutral",
          actions: { refresh: { allowed: false, disabled_reason: "请先在内网端配置中开启巡检数据采集" } },
        })),
      };
    }
  }
  return cache;
}

function displaySourceFamilies(cache) {
  const seen = new Set();
  const rows = SOURCE_FAMILIES.map(([key, label]) => {
    seen.add(key);
    return [key, label];
  });
  Object.entries(cache || {}).forEach(([key, family]) => {
    if (!key || seen.has(key)) return;
    rows.push([key, (family && family.title) || key]);
    seen.add(key);
  });
  return rows;
}

function renderSourceMatrix() {
  const cache = sourceCacheForDisplay();
  const families = displaySourceFamilies(cache);
  return `
    <section class="panel source-overview-panel">
      <div class="panel-head">
        <div>
          <h2>源文件状态总览</h2>
          <p>按源文件类型和楼栋集中展示，便于快速确认下载中、失败或已就绪状态。</p>
        </div>
      </div>
      <div class="source-matrix-wrap">
        <div class="source-matrix" style="--building-count:${BUILDINGS.length}">
          <div class="source-matrix-head source-matrix-family-head">源文件</div>
          ${BUILDINGS.map((building) => `<div class="source-matrix-head">${escapeHtml(building)}</div>`).join("")}
          ${families.map(([key, fallbackTitle]) => {
            const family = cache[key] || {};
            const rows = family.buildings || [];
            const rowByBuilding = Object.fromEntries(rows.map((row) => [row.building, row]));
            const familyTitle = family.title || fallbackTitle;
            return `
              <div class="source-family-cell">
                <div class="row-title">
                  <strong>${escapeHtml(familyTitle)}</strong>
                  <span class="pill ${statusClass(family.tone)}">${escapeHtml(family.status_text || "等待中")}</span>
                </div>
                <small>${(family.meta_lines || []).map((line) => escapeHtml(shortLine(line, 42))).join("<br>") || "等待后端状态"}</small>
              </div>
              ${BUILDINGS.map((building) => {
                if (INSPECTION_FAMILIES.includes(key) && !INSPECTION_BUILDINGS.includes(building)) {
                  return `<div class="source-status-cell"><span class="pill">不适用</span></div>`;
                }
                const row = rowByBuilding[building] || { building, source_family: key };
                const action = ((row.actions || {}).refresh || {});
                const busyKey = `${key}:${building}`;
                const disabled = state.busy.has(busyKey) || action.pending || action.allowed === false;
                const buttonAction = action.action || "refresh-building";
                const title = [
                  row.status_text || "等待中",
                  row.detail_text || "",
                  ...(row.meta_lines || []),
                  action.disabled_reason || "",
                ].filter(Boolean).join("\\n");
                const detail = shortLine(row.detail_text || "等待共享文件就绪", 34);
                const meta = (row.meta_lines || []).slice(0, 1).map((line) => shortLine(line, 34)).join("");
                return `
                  <div class="source-status-cell" title="${escapeHtml(title)}">
                    <div class="source-status-top">
                      <span class="pill ${statusClass(row.tone)}">${escapeHtml(row.status_text || "等待中")}</span>
                    </div>
                    <p>${escapeHtml(detail)}</p>
                    ${meta ? `<small>${escapeHtml(meta)}</small>` : ""}
                    <button
                      class="btn btn-secondary btn-compact"
                      data-action="${escapeHtml(buttonAction)}"
                      data-family="${escapeHtml(key)}"
                      data-building="${escapeHtml(building)}"
                      ${disabled ? "disabled" : ""}
                      title="${escapeHtml(action.disabled_reason || title)}"
                    >${state.busy.has(busyKey) ? "提交中" : "重新拉取"}</button>
                  </div>
                `;
              }).join("")}
            `;
          }).join("")}
        </div>
      </div>
    </section>
  `;
}

function renderSystemScreenshots() {
  const payload = state.systemScreenshots || {};
  const files = Array.isArray(payload.files) ? payload.files : [];
  const byPair = Object.fromEntries(files.map((item) => [`${String(item.site_building || "")}|${String(item.target_key || "")}`, item]));
  return `
    <section class="panel">
      <div class="panel-head">
        <div>
          <h2>系统截图状态</h2>
          <p>启动时会检查当天 A-E 五楼截图；每楼采集供配电、暖通 A/B 区、燃油、柴发、弱电 6 张图。</p>
          <p class="muted">日期：${escapeHtml(payload.capture_date || todayText())}</p>
        </div>
        <button class="btn btn-secondary" data-action="run-system-screenshots">检查当天截图</button>
      </div>
      ${payload.error ? `<div class="global-message global-message-danger">${escapeHtml(payload.error)}</div>` : ""}
      <div class="screenshot-grid">
        ${BUILDINGS.map((building) => {
          const readyCount = SYSTEM_SCREENSHOT_TARGETS.reduce((count, [key]) => {
            const item = byPair[`${building}|${key}`] || {};
            return count + ((item.file_exists === true && String(item.status || "") === "captured") ? 1 : 0);
          }, 0);
          return `
            <article class="mini-card screenshot-card screenshot-building-card">
              <div class="row-between">
                <strong>${escapeHtml(building)}</strong>
                <span class="pill ${readyCount === SYSTEM_SCREENSHOT_TARGETS.length ? "is-success" : "is-warning"}">
                  ${readyCount}/${SYSTEM_SCREENSHOT_TARGETS.length}
                </span>
              </div>
              <div class="screenshot-target-list">
                ${SYSTEM_SCREENSHOT_TARGETS.map(([key, label]) => {
                  const item = byPair[`${building}|${key}`] || {};
                  const ready = item.file_exists === true && String(item.status || "") === "captured";
                  const detail = ready ? (item.file_name || item.relative_path || item.file_path || "") : "等待补查";
                  return `
                    <div class="screenshot-target-row" title="${escapeHtml(detail)}">
                      <span>${escapeHtml(label)}</span>
                      <span class="pill ${ready ? "is-success" : "is-warning"}">${ready ? "已截图" : "缺失"}</span>
                    </div>
                  `;
                }).join("")}
              </div>
            </article>
          `;
        }).join("")}
      </div>
    </section>
  `;
}

function renderTasks() {
  const tasks = state.tasks || [];
  return `
    <section class="panel">
      <div class="panel-head">
        <div>
          <h2>共享任务</h2>
          <p>只展示内网共享文件相关任务。</p>
        </div>
      </div>
      <div class="task-list">
        ${tasks.length ? tasks.map((task) => {
          const id = task.task_id || task.job_id || task.id || "";
          const status = task.status_text || task.status || "-";
          return `
            <article class="task-row">
              <div>
                <strong>${escapeHtml(task.name || task.title || task.feature || "共享任务")}</strong>
                <p>${escapeHtml(task.summary || task.detail_text || task.error || "")}</p>
                <small>${escapeHtml(status)}　${escapeHtml(task.created_at || task.updated_at || "")}</small>
              </div>
              ${id ? `<button class="btn btn-ghost" data-action="cancel-task" data-task-id="${escapeHtml(id)}">取消任务</button>` : ""}
            </article>
          `;
        }).join("") : `<div class="empty">暂无共享任务</div>`}
      </div>
    </section>
  `;
}

function renderLogs() {
  return `
    <section class="panel">
      <div class="panel-head"><h2>系统日志</h2></div>
      <pre class="log-box">${escapeHtml((state.logs || []).slice(-120).join("\n") || "等待日志...")}</pre>
    </section>
  `;
}

function renderStatus() {
  return `
    ${summaryCards()}
    ${alarmCollectionPanel()}
    <section class="action-bar">
      <button class="btn btn-primary" data-action="refresh-all">刷新状态</button>
      <button class="btn btn-secondary" data-action="refresh-current-hour">立即下载当前小时常规源文件</button>
      <button class="btn btn-secondary" data-action="self-check">共享目录自检</button>
    </section>
    ${renderPageSlots()}
    ${renderSystemScreenshots()}
    ${renderSourceMatrix()}
    ${renderTasks()}
    ${renderLogs()}
  `;
}

function siteRows() {
  const sites = (((state.config || {}).common || {}).internal_source_sites || []);
  const byBuilding = Object.fromEntries(sites.map((site) => [site.building, site]));
  return BUILDINGS.map((building) => byBuilding[building] || { building, enabled: false, host: "", username: "", password: "" });
}

function renderConfig() {
  const config = state.config || {};
  const common = config.common || {};
  const bridge = common.shared_bridge || {};
  const cache = common.internal_source_cache || {};
  const inspectionEnabled = config.features?.inspection_data?.enabled === true;
  const paths = common.paths || {};
  return `
    ${alarmCollectionPanel()}
    ${alarmDatabasePanel()}
    <section class="panel">
      <div class="panel-head">
        <div>
          <h2>内网端配置</h2>
          <p>仅保留内网采集端所需配置。保存后立即重新加载后端配置。</p>
        </div>
      </div>
      <form id="config-form" class="config-form">
        <label>
          <span>共享目录</span>
          <input name="sharedRoot" value="${escapeHtml(bridge.internal_root_dir || bridge.root_dir || "")}" />
        </label>
        <label>
          <span>业务下载目录</span>
          <input name="businessRoot" value="${escapeHtml(paths.business_root_dir || "")}" />
        </label>
        <label>
          <span>运行数据目录</span>
          <input name="runtimeRoot" value="${escapeHtml(paths.runtime_state_root || ".runtime")}" />
        </label>
        <div class="inline-fields">
          <label>
            <span>启用共享下载</span>
            <select name="cacheEnabled">
              <option value="true" ${cache.enabled !== false ? "selected" : ""}>启用</option>
              <option value="false" ${cache.enabled === false ? "selected" : ""}>停用</option>
            </select>
          </label>
          <label>
            <span>启动后自动拉取</span>
            <select name="runOnStartup">
              <option value="true" ${cache.run_on_startup !== false ? "selected" : ""}>启用</option>
              <option value="false" ${cache.run_on_startup === false ? "selected" : ""}>停用</option>
            </select>
          </label>
          <label>
            <span>状态检查间隔秒</span>
            <input name="checkInterval" type="number" min="5" value="${escapeHtml(cache.check_interval_sec || 30)}" />
          </label>
        </div>
        <label class="checkbox-cell">
          <input name="inspectionEnabled" type="checkbox" ${inspectionEnabled ? "checked" : ""} />
          <span>D/E楼电气、暖通巡检采集（每两小时）</span>
        </label>
        <h3>五楼内网页面</h3>
        <div class="site-table">
          <div class="site-head">楼栋</div>
          <div class="site-head">启用</div>
          <div class="site-head">IP / 主机地址</div>
          <div class="site-head">账号</div>
          <div class="site-head">密码</div>
          ${siteRows().map((site, index) => `
            <input type="hidden" name="siteBuilding${index}" value="${escapeHtml(site.building)}" />
            <div class="site-building">${escapeHtml(site.building)}</div>
            <label class="checkbox-cell"><input name="siteEnabled${index}" type="checkbox" ${site.enabled !== false ? "checked" : ""} /></label>
            <input name="siteHost${index}" value="${escapeHtml(site.host || site.url || "")}" />
            <input name="siteUsername${index}" value="${escapeHtml(site.username || "")}" />
            <input name="sitePassword${index}" value="${escapeHtml(site.password || "")}" />
          `).join("")}
        </div>
        <div class="action-bar">
          <button class="btn btn-primary" type="submit" ${state.saving ? "disabled" : ""}>${state.saving ? "保存中..." : "保存配置"}</button>
          <button class="btn btn-secondary" type="button" data-action="reload-config">重新读取</button>
        </div>
      </form>
    </section>
  `;
}

function render() {
  const app = document.getElementById("app");
  if (!app) return;
  // Overall console refreshes retain the database form node and its unsaved inputs.
  const databasePanel = state.view === "config" ? document.getElementById("alarm-database-panel") : null;
  const active = document.activeElement;
  app.innerHTML = `
    <div class="app-shell internal-shell">
      <header class="ops-top-nav">
        <div class="ops-top-nav-main">
          <div class="ops-top-nav-brand">
            <span class="ops-top-nav-kicker">QJPT 内网采集端</span>
            <div class="ops-top-nav-title-row">
              <h1 class="ops-top-nav-title">内网源文件采集控制台</h1>
              <span class="version-inline">固定内网端</span>
            </div>
          </div>
          <nav class="ops-page-nav">
            <button class="btn ${state.view === "status" ? "btn-primary is-active" : "btn-ghost"}" data-action="nav" data-view="status">状态</button>
            <button class="btn ${state.view === "config" ? "btn-primary is-active" : "btn-ghost"}" data-action="nav" data-view="config">配置</button>
          </nav>
        </div>
      </header>
      ${state.message ? `<div class="global-message global-message-info">${escapeHtml(state.message)}</div>` : ""}
      ${state.error ? `<div class="global-message global-message-danger">${escapeHtml(state.error)}</div>` : ""}
      <main class="internal-main">${state.view === "config" ? renderConfig() : renderStatus()}</main>
    </div>
  `;
  if (databasePanel) {
    document.getElementById("alarm-database-panel").replaceWith(databasePanel);
    if (databasePanel.contains(active)) active.focus({ preventScroll: true });
  } else if (state.view === "config") {
    updateAlarmDatabasePanel({ fill: true });
  }
  document.body.classList.remove("app-boot-pending");
  const overlay = document.getElementById("app-boot-overlay");
  if (overlay) overlay.classList.add("is-hidden");
}

function collectConfigPayload() {
  const form = document.getElementById("config-form");
  const field = (name) => form.elements[name];
  const current = state.config || { version: 3, common: {} };
  const common = current.common || {};
  const sites = BUILDINGS.map((_, index) => ({
    building: field(`siteBuilding${index}`).value,
    enabled: field(`siteEnabled${index}`).checked,
    host: field(`siteHost${index}`).value.trim(),
    username: field(`siteUsername${index}`).value.trim(),
    password: field(`sitePassword${index}`).value,
    url: null,
  }));
  const sharedRoot = field("sharedRoot").value.trim();
  return {
    version: current.version || 3,
    features: {
      ...(current.features || {}),
      inspection_data: { ...(current.features?.inspection_data || {}), enabled: field("inspectionEnabled").checked },
    },
    common: {
      console: common.console || {},
      deployment: {
        ...(common.deployment || {}),
        role_mode: "internal",
        last_started_role_mode: "internal",
        node_label: "内网端",
      },
      paths: {
        ...(common.paths || {}),
        business_root_dir: field("businessRoot").value.trim(),
        runtime_state_root: field("runtimeRoot").value.trim() || ".runtime",
      },
      internal_source_sites: sites,
      internal_source_cache: {
        ...(common.internal_source_cache || {}),
        enabled: field("cacheEnabled").value === "true",
        run_on_startup: field("runOnStartup").value === "true",
        check_interval_sec: Math.max(5, Number(field("checkInterval").value || 30)),
      },
      shared_bridge: {
        ...(common.shared_bridge || {}),
        enabled: true,
        root_dir: sharedRoot,
        internal_root_dir: sharedRoot,
      },
    },
  };
}

async function handleAction(event) {
  const target = event.target.closest("[data-action]");
  if (!target) return;
  const action = target.dataset.action;
  let busyKey = "";
  if (action === "nav") {
    state.view = target.dataset.view || "status";
    history.replaceState(null, "", state.view === "config" ? "/internal/config" : "/internal/status");
    render();
    if (state.view === "config") {
      void loadAlarmDatabase();
      if (!state.config) await refreshAll({ silent: true });
      else void loadAlarmCollection();
    }
    return;
  }
  if (action === "alarm-collection-toggle" || action === "alarm-collection-pair") {
    if (alarmCollection.data) {
      const enabled = alarmCollection.data.enabled;
      const pairing = action === "alarm-collection-pair";
      await setAlarmCollection(pairing ? enabled : !enabled, pairing);
    }
    return;
  }
  if (action === "alarm-collection-reload") {
    await loadAlarmCollection();
    return;
  }
  if (action === "alarm-database-reload") {
    await loadAlarmDatabase();
    return;
  }
  try {
    if (action === "refresh-all" || action === "reload-config") {
      await refreshAll();
    } else if (action === "self-check") {
      setMessage("正在执行共享目录自检...");
      const payload = await api("/api/bridge/shared-root/self-check", { method: "POST", body: "{}" });
      setMessage(payload.status_text || payload.message || "共享目录自检完成");
      await refreshAll({ silent: true });
    } else if (action === "refresh-current-hour") {
      setMessage("已提交当前小时常规源文件下载...");
      const payload = await api("/api/bridge/source-cache/refresh-current-hour", { method: "POST", body: "{}" });
      setMessage(payload.message || "已开始下载当前小时常规源文件");
      await refreshAll({ silent: true });
    } else if (action === "run-system-screenshots") {
      setMessage("已提交当天系统截图检查...");
      const payload = await api("/api/bridge/system-screenshots/run", {
        method: "POST",
        body: JSON.stringify({
          capture_date: todayText(),
          force: false,
        }),
      });
      setMessage(payload.message || "已开始检查当天系统截图");
      await refreshAll({ silent: true });
    } else if (action === "run-alarm-rule-export") {
      const building = target.dataset.building || "";
      busyKey = `alarm_rule_export_family:${building}`;
      state.busy.add(busyKey);
      render();
      const payload = await api("/api/alarm-rule-export/run", {
        method: "POST",
        body: JSON.stringify({
          buildings: building || null,
        }),
        timeoutMs: 12000,
      });
      state.busy.delete(busyKey);
      setMessage(payload.message || `已提交${building || "本月"}告警规则导出检查`);
      await loadAlarmRuleExportStatus();
      await refreshAll({ silent: true });
    } else if (action === "refresh-building") {
      const family = target.dataset.family || "";
      const building = target.dataset.building || "";
      if (INSPECTION_FAMILIES.includes(family) && !INSPECTION_BUILDINGS.includes(building)) {
        setMessage(`${text(building, "当前楼栋")}不适用巡检数据源文件，已忽略刷新`, true);
        return;
      }
      if (INSPECTION_FAMILIES.includes(family) && state.config?.features?.inspection_data?.enabled !== true) {
        setMessage("巡检数据采集未启用，请先在内网端配置中开启", true);
        return;
      }
      busyKey = `${family}:${building}`;
      state.busy.add(busyKey);
      render();
      const payload = await api(query("/api/bridge/source-cache/refresh-building-latest", { source_family: family, building }), {
        method: "POST",
        body: "{}",
      });
      state.busy.delete(busyKey);
      setMessage(payload.message || `已开始重新拉取 ${building}`);
      await refreshAll({ silent: true });
    } else if (action === "cancel-task") {
      const taskId = target.dataset.taskId || "";
      if (!taskId) return;
      const payload = await api(`/api/bridge/tasks/${encodeURIComponent(taskId)}/cancel`, { method: "POST", body: "{}" });
      setMessage(payload.accepted ? "任务取消请求已提交" : "任务取消完成");
      await refreshAll({ silent: true });
    }
  } catch (error) {
    if (busyKey) state.busy.delete(busyKey);
    setMessage(error.message, true);
  }
}

async function handleSubmit(event) {
  if (event.target.id === "alarm-database-form") {
    event.preventDefault();
    await saveAlarmDatabase(event.target);
    return;
  }
  if (event.target.id !== "config-form") return;
  event.preventDefault();
  try {
    state.saving = true;
    render();
    const payload = collectConfigPayload();
    const result = await api("/api/config", {
      method: "PUT",
      body: JSON.stringify(payload),
    });
    state.config = result.config || payload;
    setMessage("内网端配置已保存");
    await refreshAll({ silent: true });
  } catch (error) {
    setMessage(`保存配置失败：${error.message}`, true);
  } finally {
    state.saving = false;
    render();
  }
}

document.addEventListener("click", handleAction);
document.addEventListener("submit", handleSubmit);

render();
refreshAll({ silent: true });
if (state.view === "config") void loadAlarmDatabase();
setInterval(() => {
  // Settings refresh explicitly so polling cannot replace unsaved form values.
  if (state.view === "config") void loadAlarmCollection();
  else void refreshAll({ silent: true });
}, RUNTIME_STATUS_REFRESH_MS);
