import {
  buildHandoverReviewCapacityDownloadUrl,
  buildHandoverReviewDeliveryDownloadUrl,
  buildHandoverReviewDownloadUrl,
  claimHandoverReview110kvLockApi,
  claimHandoverReviewLockApi,
  confirmHandoverReviewApi,
  downloadHandoverReviewStationHSignaturePreviewApi,
  downloadHandoverReviewStationHDutyFocusImageApi,
  downloadHandoverReviewStationHHandoverLogPrintApi,
  getHandoverEngineerDirectoryApi,
  getHandoverInspectionAccessApi,
  getJobApi,
  getHandoverReviewApi,
  getHandoverReview110StationStatusApi,
  getHandoverReviewStationHStatusApi,
  getHandoverReviewBootstrapApi,
  getHandoverReviewHistoryApi,
  getHandoverReviewSnapshotApi,
  getHandoverReviewStatusApi,
  heartbeatHandoverReview110kvLockApi,
  parseHandoverReview110StationFileApi,
  heartbeatHandoverReviewLockApi,
  markHandoverReview110kvDirtyApi,
  releaseHandoverReview110kvLockApi,
  releaseHandoverReviewLockApi,
  retryHandoverReviewCloudSyncApi,
  refreshHandoverReviewEventSectionsApi,
  getMaintenanceRecurringApi,
  saveMaintenanceRecurringApi,
  deleteMaintenanceRecurringApi,
  refreshHandoverReviewStationHSignaturesApi,
  refreshHandoverReviewStationHTrainingApi,
  regenerateHandoverReviewStationHDutyFocusImageApi,
  saveHandoverReview110StationParsedRowsApi,
  saveHandoverReviewApi,
  saveHandoverReview110kvApi,
  saveHandoverReviewStationHApi,
  saveStationHOperatingReadingsApi,
  uploadHandoverReviewStationHApi,
  prepareHandoverReviewCapacityImageApi,
  prepareHandoverReviewDeliveryApi,
  sendHandoverReviewCapacityImageApi,
  regenerateHandoverReviewApi,
  regenerateHandoverReviewFromFilesApi,
  retryHandoverReview110StationCloudSyncApi,
  uploadHandoverReview110StationFileApi,
  updateHandoverReviewCloudSyncApi,
} from "./api_client.js";
import { HANDOVER_REVIEW_TEMPLATE } from "./handover_review_template.js";
import { createHandoverReviewDisplayUiHelpers } from "./handover_review_display_ui_helpers.js";
import { createHandoverReviewDocumentEditHelpers } from "./handover_review_document_edit_helpers.js";
import {
  createHandoverReviewActionHelpers,
  emptyAttachmentDelivery,
  normalizeAttachmentDelivery,
  resolveAttachmentDeliveryGate,
  resolveAttachmentDeliveryUi,
  waitForBackgroundJob,
} from "./handover_review_action_helpers.js";
import { appendTrainingRows, TRAINING_COLUMNS } from "./handover_training_helpers.js";
import { createMaintenanceRecurringHelpers } from "./handover_maintenance_recurring_helpers.js";

const FALLBACK_COLUMN_LETTERS = ["B", "C", "D", "E", "F", "G", "H", "I"];
const DEFAULT_FOOTER_INVENTORY_COLUMNS = [
  { key: "B", label: "交接工具名称", source_cols: ["B"], span: 1 },
  { key: "C", label: "存放位置", source_cols: ["C", "D"], span: 2 },
  { key: "E", label: "数量", source_cols: ["E"], span: 1 },
  { key: "F", label: "是否存在损坏", source_cols: ["F"], span: 1 },
  { key: "G", label: "其他补充说明", source_cols: ["G"], span: 1 },
  { key: "H", label: "清点确认人（接班）", source_cols: ["H"], span: 1 },
];
const REVIEW_PATH_RE = /^\/handover\/review\/([a-e](?:楼)?|h(?:楼)?|110(?:站)?)\/?$/i;
const DEFAULT_POLL_INTERVAL_MS = 5000;
const MIN_POLL_INTERVAL_MS = 5000;
const REVIEW_LOCK_HEARTBEAT_MS = 15000;
const SUBSTATION_110KV_AUTO_SAVE_DEBOUNCE_MS = 350;
const SUBSTATION_110KV_PREVIEW_SYNC_DEBOUNCE_MS = 150;
const SUBSTATION_110KV_LOCK_RELEASE_IDLE_MS = 10000;
const REVIEW_CLIENT_ID_STORAGE_KEY = "handover_review_client_id";
const REVIEW_CLIENT_LABEL_STORAGE_KEY = "handover_review_client_label";
const HANDOVER_REVIEW_STATUS_BROADCAST_KEY = "handover_review_status_broadcast_v1";
const CAPACITY_ROOM_TRACKED_CELLS = [
  "Z69", "AA69", "AC69", "Z79", "AA79", "AC79", "Z89", "AA89", "AC89",
  "Z103", "AA103", "AC103", "Z109", "AA109", "AC109", "Z117", "AA117", "AC117",
  "Z127", "AA127", "AC127", "Z129", "AA129", "AC129", "Z149", "AA149", "AC149",
  "Z169", "AA169", "AC169",
];
const CAPACITY_SYNC_TRACKED_CELLS = [
  "C3", "G3", "B4", "F4", "H6", "F8", "B6", "D6", "F6", "D8", "B7", "D7",
  "B10", "D10", "B15", "D15", "F15", "B13", "D13",
  ...CAPACITY_ROOM_TRACKED_CELLS,
];
const OUTDOOR_TEMPERATURE_CELLS = ["B7", "D7"];
const STATION_H_DUTY_FOCUS_BUILDINGS = ["A楼", "B楼", "C楼", "D楼", "E楼"];
const STATION_H_DUTY_FOCUS_MODES = ["制冷", "预冷", "板换", "△"];
const SUBSTATION_110KV_ROWS = [
  { row_id: "incoming_akai", label: "阿开", group: "incoming" },
  { row_id: "incoming_ajia", label: "阿家", group: "incoming" },
  { row_id: "transformer_1", label: "1#主变", group: "transformer" },
  { row_id: "transformer_2", label: "2#主变", group: "transformer" },
  { row_id: "transformer_3", label: "3#主变", group: "transformer" },
  { row_id: "transformer_4", label: "4#主变", group: "transformer" },
];
const SUBSTATION_110KV_VALUE_KEYS = ["line_voltage", "current", "power_kw", "power_factor", "load_rate"];
const STATION_110_MAIN_TRANSFORMER_ROWS = [
  { transformer_name: "1号主变", line_name: "阿开线" },
  { transformer_name: "2号主变", line_name: "阿开线" },
  { transformer_name: "3号主变", line_name: "阿家线" },
  { transformer_name: "4号主变", line_name: "阿家线" },
];
const STATION_110_MAIN_TRANSFORMER_VALUE_KEYS = [
  "line_name",
  "current_a",
  "load_kw",
  "load_rate",
  "oil_temp",
  "tap_position",
  "gis_status",
];

function shiftTextFromCode(shift) {
  const normalized = String(shift || "").trim().toLowerCase();
  if (normalized === "day") return "白班";
  if (normalized === "night") return "夜班";
  return String(shift || "").trim() || "-";
}

function normalizePersonName(value) {
  return String(value ?? "").replace(/\s+/g, "").trim();
}

function splitPersonNames(value) {
  const seen = new Set();
  return String(value ?? "")
    .split(/[、,，;；/\\\s]+/)
    .map((item) => item.trim())
    .filter(Boolean)
    .filter((item) => {
      const key = normalizePersonName(item);
      if (!key || seen.has(key)) return false;
      seen.add(key);
      return true;
    });
}

function joinPersonNames(names) {
  return (Array.isArray(names) ? names : [])
    .map((item) => String(item ?? "").trim())
    .filter(Boolean)
    .join("、");
}

function togglePersonNameValue(value, name, { max = 0 } = {}) {
  const target = String(name ?? "").trim();
  if (!target) return String(value ?? "");
  const targetKey = normalizePersonName(target);
  const names = splitPersonNames(value);
  const existingIndex = names.findIndex((item) => normalizePersonName(item) === targetKey);
  if (existingIndex >= 0) {
    names.splice(existingIndex, 1);
    return joinPersonNames(names);
  }
  names.push(target);
  const capped = max > 0 && names.length > max ? names.slice(names.length - max) : names;
  return joinPersonNames(capped);
}

function hasPersonNameValue(value, name) {
  const target = normalizePersonName(name);
  if (!target) return false;
  return splitPersonNames(value).some((item) => normalizePersonName(item) === target);
}

function normalizeHeaderLabel(value) {
  return String(value ?? "").replace(/\s+/g, "").trim();
}

function syncReviewSelectionToUrl({ sessionId = "", isLatest = false, dutyDate = "", dutyShift = "" } = {}) {
  if (typeof window === "undefined" || !window.history?.replaceState) return;
  const url = new URL(window.location.href);
  url.searchParams.delete("session_id");
  url.searchParams.delete("duty_date");
  url.searchParams.delete("duty_shift");
  if (sessionId && !isLatest) {
    url.searchParams.set("session_id", sessionId);
  } else if (dutyDate && ["day", "night"].includes(String(dutyShift || "").trim().toLowerCase())) {
    url.searchParams.set("duty_date", String(dutyDate || "").trim());
    url.searchParams.set("duty_shift", String(dutyShift || "").trim().toLowerCase());
  }
  window.history.replaceState(window.history.state, "", `${url.pathname}${url.search}${url.hash}`);
}

function basenameFromPath(input) {
  const text = String(input || "").trim();
  if (!text) return "";
  const parts = text.split(/[\\/]/).filter(Boolean);
  return parts.length ? parts[parts.length - 1] : text;
}

function parseDownloadFilename(contentDisposition = "", fallbackName = "") {
  const header = String(contentDisposition || "").trim();
  if (header) {
    const utf8Match = header.match(/filename\*\s*=\s*UTF-8''([^;]+)/i);
    if (utf8Match && utf8Match[1]) {
      try {
        return decodeURIComponent(String(utf8Match[1] || "").trim());
      } catch (_error) {
        // ignore malformed utf8 filename and fall through
      }
    }
    const plainMatch = header.match(/filename\s*=\s*"?([^\";]+)"?/i);
    if (plainMatch && plainMatch[1]) {
      return String(plainMatch[1] || "").trim();
    }
  }
  return basenameFromPath(fallbackName) || "download.xlsx";
}

async function readDownloadError(response) {
  const fallback = `下载失败（HTTP ${response?.status || "?"}）`;
  const contentType = String(response?.headers?.get("content-type") || "").toLowerCase();
  try {
    if (contentType.includes("application/json")) {
      const payload = await response.json();
      if (payload && typeof payload === "object") {
        const detail = payload.detail || payload.error || payload.message;
        if (typeof detail === "string" && detail.trim()) return detail.trim();
        if (detail && typeof detail === "object") return JSON.stringify(detail);
      }
    }
    const text = await response.text();
    return String(text || "").trim() || fallback;
  } catch (_error) {
    return fallback;
  }
}

async function triggerBrowserDownload(url, fallbackName = "", onPreparing) {
  const controller = new AbortController();
  const timeout = window.setTimeout(() => controller.abort(), 270000);
  try {
    return await fetchBrowserDownload(url, fallbackName, controller.signal, onPreparing);
  } catch (error) {
    if (controller.signal.aborted) {
      throw new Error("下载等待超时。文件可能仍在后台同步，请稍后重试。");
    }
    throw error;
  } finally {
    window.clearTimeout(timeout);
  }
}

async function fetchBrowserDownload(url, fallbackName, signal, onPreparing) {
  let requestUrl = String(url || "");
  const fetchFile = () => window.fetch(requestUrl, { method: "GET", cache: "no-store", signal });
  let response = await fetchFile();
  while (response.status === 202) {
    const pending = await response.json();
    if (!pending.job_id || !Number.isInteger(pending.document_revision)) {
      throw new Error("文件准备状态无效，请重新下载。");
    }
    onPreparing?.();
    const pollUrl = new URL(requestUrl, window.location.href);
    pollUrl.searchParams.set("xlsx_job_id", pending.job_id);
    pollUrl.searchParams.set("expected_document_revision", String(pending.document_revision));
    requestUrl = pollUrl.toString();
    await new Promise((resolve) => window.setTimeout(resolve, 2000));
    response = await fetchFile();
  }
  if (!response.ok) {
    const detail = await readDownloadError(response);
    const error = new Error(detail);
    error.httpStatus = response.status;
    error.responseText = detail;
    error.responseRawText = detail;
    throw error;
  }
  const warningBase64 = String(response.headers.get("x-handover-download-warning-base64") || "").trim();
  let warning = "";
  if (warningBase64) {
    try {
      const binary = window.atob(warningBase64);
      const bytes = Uint8Array.from(binary, (char) => char.charCodeAt(0));
      warning = new TextDecoder("utf-8").decode(bytes).trim();
    } catch (_error) {
      warning = "";
    }
  }
  const blob = await response.blob();
  const objectUrl = window.URL.createObjectURL(blob);
  const anchor = document.createElement("a");
  anchor.href = objectUrl;
  const downloadName = parseDownloadFilename(response.headers.get("content-disposition"), fallbackName);
  if (downloadName) {
    anchor.download = downloadName;
  }
  anchor.rel = "noopener";
  anchor.style.display = "none";
  document.body.appendChild(anchor);
  anchor.click();
  anchor.remove();
  window.setTimeout(() => window.URL.revokeObjectURL(objectUrl), 1000);
  return { warning };
}

function badgeVm(text, tone = "neutral", emphasis = "soft", icon = "dot") {
  return {
    text: String(text || "").trim() || "-",
    tone,
    emphasis,
    icon,
  };
}

function randomHex(size = 8) {
  let output = "";
  while (output.length < size) {
    output += Math.random().toString(16).slice(2);
  }
  return output.slice(0, size);
}

function ensureReviewClientIdentity() {
  const fallbackId = `review-${randomHex(8)}`;
  const buildLabel = (id) => `终端-${String(id || "").trim().slice(-4).toUpperCase() || "----"}`;
  if (typeof window === "undefined" || !window.sessionStorage) {
    return {
      clientId: fallbackId,
      holderLabel: buildLabel(fallbackId),
    };
  }
  try {
    let clientId = String(window.sessionStorage.getItem(REVIEW_CLIENT_ID_STORAGE_KEY) || "").trim();
    if (!clientId) {
      clientId = fallbackId;
      window.sessionStorage.setItem(REVIEW_CLIENT_ID_STORAGE_KEY, clientId);
    }
    let holderLabel = String(window.sessionStorage.getItem(REVIEW_CLIENT_LABEL_STORAGE_KEY) || "").trim();
    if (!holderLabel) {
      holderLabel = buildLabel(clientId);
      window.sessionStorage.setItem(REVIEW_CLIENT_LABEL_STORAGE_KEY, holderLabel);
    }
    return { clientId, holderLabel };
  } catch (_error) {
    return {
      clientId: fallbackId,
      holderLabel: buildLabel(fallbackId),
    };
  }
}

function broadcastHandoverReviewStatusChange(payload = {}) {
  if (typeof window === "undefined" || !window.localStorage) return;
  try {
    const sessionPayload = payload?.session && typeof payload.session === "object" ? payload.session : {};
    const batchPayload = payload?.batch_status && typeof payload.batch_status === "object" ? payload.batch_status : {};
    window.localStorage.setItem(
      HANDOVER_REVIEW_STATUS_BROADCAST_KEY,
      JSON.stringify({
        ts: Date.now(),
        building: String(sessionPayload.building || "").trim(),
        session_id: String(sessionPayload.session_id || "").trim(),
        batch_key: String(batchPayload.batch_key || sessionPayload.batch_key || "").trim(),
        revision: Number(sessionPayload.revision || 0),
        confirmed: Boolean(sessionPayload.confirmed),
      }),
    );
  } catch (_error) {
    // ignore cross-tab sync failures
  }
}

function cloneDeep(value) {
  if (typeof structuredClone === "function") {
    try {
      return structuredClone(value ?? null);
    } catch (_error) {
      // Fall through to JSON clone for plain-document payloads.
    }
  }
  return JSON.parse(JSON.stringify(value ?? null));
}

function normalizeField(field) {
  const cell = String(field?.cell || "").trim().toUpperCase();
  return {
    cell,
    label: String(field?.label || cell || "字段"),
    value: String(field?.value ?? ""),
    read_only: Boolean(field?.read_only),
  };
}

function normalizeFixedBlock(block, index) {
  const blockId = String(block?.id || `block_${index}`).trim() || `block_${index}`;
  const title = String(block?.title || blockId).trim() || blockId;
  const fields = Array.isArray(block?.fields) ? block.fields.map(normalizeField) : [];
  return { id: blockId, title, fields };
}

function normalizeCoolingPumpPressures(raw = {}) {
  const rawTanks = raw?.tanks && typeof raw.tanks === "object" ? raw.tanks : {};
  const tanks = {};
  ["west", "east"].forEach((zone) => {
    const tank = rawTanks?.[zone] && typeof rawTanks[zone] === "object" ? rawTanks[zone] : {};
    tanks[zone] = {
      zone,
      zone_label: String(tank.zone_label || (zone === "east" ? "东区" : "西区")).trim(),
      temperature: String(tank.temperature ?? ""),
      level: String(tank.level ?? ""),
    };
  });
  const rows = Array.isArray(raw?.rows)
    ? raw.rows
        .filter((row) => row && typeof row === "object")
        .map((row) => {
          const zone = String(row.zone || "").trim().toLowerCase();
          const unit = Number.parseInt(String(row.unit || 0), 10) || 0;
          return {
            row_id: String(row.row_id || `${zone}:${unit}`).trim(),
            zone,
            zone_label: String(row.zone_label || (zone === "east" ? "东区" : "西区")).trim(),
            unit,
            unit_label: String(row.unit_label || (unit ? `${unit}#制冷单元` : "制冷单元")).trim(),
            position: Number.parseInt(String(row.position || 0), 10) || 0,
            mode_text: String(row.mode_text || "").trim(),
            inlet_pressure: String(row.inlet_pressure ?? ""),
            outlet_pressure: String(row.outlet_pressure ?? ""),
            cooling_tower_level: String(row.cooling_tower_level ?? ""),
          };
        })
        .filter((row) => row.zone && row.unit > 0)
    : [];
  const secondaryRows = Array.isArray(raw?.secondary_rows)
    ? raw.secondary_rows
        .filter((row) => row && typeof row === "object")
        .map((row) => {
          const zone = String(row.zone || "").trim().toLowerCase();
          const unit = Number.parseInt(String(row.unit || 0), 10) || 0;
          return {
            row_id: String(row.row_id || `secondary:${zone}:${unit}`).trim(),
            zone,
            zone_label: String(row.zone_label || (zone === "east" ? "东区" : "西区")).trim(),
            unit,
            unit_label: String(row.unit_label || (unit ? `${unit}#二次泵` : "二次泵")).trim(),
            position: Number.parseInt(String(row.position || 0), 10) || 0,
            frequency: String(row.frequency ?? ""),
            inlet_pressure: String(row.inlet_pressure ?? ""),
            outlet_pressure: String(row.outlet_pressure ?? ""),
          };
        })
        .filter((row) => row.zone && row.unit > 0)
    : [];
  const primaryRows = Array.isArray(raw?.primary_rows)
    ? raw.primary_rows
        .filter((row) => row && typeof row === "object")
        .map((row) => {
          const zone = String(row.zone || "").trim().toLowerCase();
          const unit = Number.parseInt(String(row.unit || 0), 10) || 0;
          return {
            row_id: String(row.row_id || `primary:${zone}:${unit}`).trim(),
            zone,
            zone_label: String(row.zone_label || (zone === "east" ? "东区" : "西区")).trim(),
            unit,
            unit_label: String(row.unit_label || (unit ? `${unit}#一次泵` : "一次泵")).trim(),
            position: Number.parseInt(String(row.position || 0), 10) || 0,
            mode_text: String(row.mode_text || "").trim(),
            frequency: String(row.frequency ?? ""),
            inlet_pressure: String(row.inlet_pressure ?? ""),
            outlet_pressure: String(row.outlet_pressure ?? ""),
          };
        })
        .filter((row) => row.zone && row.unit > 0)
    : [];
  return { rows, tanks, primary_rows: primaryRows, secondary_rows: secondaryRows };
}

const HANDOVER_REVIEW_110_STATION_TEMPLATE = `
  <div class="review-shell">
    <header class="review-header review-header-sticky">
      <div class="review-header-main">
        <div class="review-header-copy">
          <h1 class="review-title">110站</h1>
          <p class="review-subtitle">{{ batchText }}</p>
        </div>
        <div class="review-header-actions">
          <button class="btn btn-secondary btn-mini" @click="refreshStatus" :disabled="loading || parsing || uploading || retrying">刷新</button>
          <button class="btn btn-warning btn-mini" @click="retryCloudSync" :disabled="!canRetryCloudSync">
            {{ retrying ? "正在重试..." : "重试写入110班次附件多维记录" }}
          </button>
          <a v-if="cloudUrl" class="btn btn-secondary btn-mini" :href="cloudUrl" target="_blank" rel="noopener noreferrer">打开班次附件多维记录</a>
        </div>
      </div>
      <div class="review-meta-row review-meta-row-rich">
        <span class="status-badge status-badge-soft tone-info icon-dot">{{ uploadStatusText }}</span>
        <span class="status-badge status-badge-soft" :class="'tone-' + cloudTone">{{ cloudStatusText }}</span>
      </div>
      <div v-if="statusText" class="review-status-line review-status-info">{{ statusText }}</div>
      <div v-if="errorText" class="review-status-line review-status-danger">{{ errorText }}</div>
    </header>

    <section class="review-current-view-section">
      <article class="review-card">
        <div class="review-card-head"><h2>上传110站交接班文件</h2></div>
        <div class="review-fixed-fields review-current-view-fields">
          <label class="review-field">
            <span class="review-field-label">日期</span>
            <input class="review-input" type="date" v-model="dutyDate" :disabled="loading || parsing || uploading || retrying" @change="onStation110DutyChange" />
          </label>
          <label class="review-field">
            <span class="review-field-label">班次</span>
            <select class="review-input" v-model="dutyShift" :disabled="loading || parsing || uploading || retrying" @change="onStation110DutyChange">
              <option value="day">白班</option>
              <option value="night">夜班</option>
            </select>
          </label>
          <label class="review-field review-field-wide">
            <span class="review-field-label">110站 Excel</span>
            <input class="review-input" type="file" accept=".xlsx,.xlsm" :disabled="loading || parsing || uploading || retrying" @change="onFileChange" />
            <small class="review-field-hint">第1个sheet写入班次附件多维记录“110”页；白班取第2个sheet，夜班取第3个sheet的110KV数据回填各楼审核页。</small>
          </label>
          <button class="btn btn-secondary btn-mini" @click="parseFile" :disabled="!selectedFile || parsing || uploading || retrying">
            {{ parsing ? "正在解析..." : "解析预览" }}
          </button>
          <button class="btn btn-primary btn-mini" @click="uploadFile" :disabled="!selectedFile || parsing || uploading || retrying">
            {{ uploading ? "正在上传..." : "上传并写入班次附件多维记录" }}
          </button>
        </div>
      </article>
    </section>

    <section v-if="loading" class="review-empty-card">正在加载110站状态...</section>
    <template v-else>
      <section class="review-shared-grid station-110-preview-grid">
        <article class="review-card">
          <div class="review-card-head"><h2>文件状态</h2></div>
          <div class="review-fixed-fields review-current-view-fields">
            <label class="review-field">
              <span class="review-field-label">文件名</span>
              <input class="review-input" :value="upload.original_filename || '-'" readonly />
            </label>
            <label class="review-field">
              <span class="review-field-label">上传时间</span>
              <input class="review-input" :value="upload.uploaded_at || '-'" readonly />
            </label>
            <label class="review-field">
              <span class="review-field-label">第1个sheet识别行数</span>
              <input class="review-input" :value="sourceSheetText" readonly />
            </label>
            <label class="review-field">
              <span class="review-field-label">110KV数据sheet</span>
              <input class="review-input" :value="substationSheetText" readonly />
            </label>
          </div>
        </article>

        <article class="review-card">
          <div class="review-card-head review-card-head-actions">
            <div>
              <h2>110KV识别结果</h2>
              <p class="review-card-subtitle">解析后可直接修改，保存后同步给各楼审核页110KV卡片。</p>
            </div>
            <button class="btn btn-primary btn-mini" type="button" :disabled="!canSaveParsedRows" @click="saveParsedRows">
              {{ savingParsedRows ? "保存中..." : (parsedRowsDirty || mainTransformerRowsDirty) ? "保存识别结果" : "已保存" }}
            </button>
          </div>
          <div v-if="!parsedRows.length" class="review-empty-inline">暂无已解析的110KV数据</div>
          <div v-else class="review-table-wrap station-110-table-wrap">
            <table class="review-table review-substation-table station-110-preview-table">
              <thead>
                <tr>
                  <th>进线/主变</th>
                  <th>线电压</th>
                  <th>电流/输出电流</th>
                  <th>当前功率KW</th>
                  <th>功率因数</th>
                  <th>负载率</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(row, rowIndex) in parsedRows" :key="row.row_id">
                  <th>{{ row.label }}</th>
                  <td>
                    <input class="review-input review-compact-input" :value="row.line_voltage" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateParsedRowCell(rowIndex, 'line_voltage', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.current" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateParsedRowCell(rowIndex, 'current', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.power_kw" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateParsedRowCell(rowIndex, 'power_kw', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.power_factor" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateParsedRowCell(rowIndex, 'power_factor', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.load_rate" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateParsedRowCell(rowIndex, 'load_rate', $event.target.value)" />
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </article>

        <article class="review-card">
          <div class="review-card-head">
            <div>
              <h2>110主变多维识别结果</h2>
              <p class="review-card-subtitle">跟随H楼班次附件多维记录同步上传到110主变多维表；缺失项可在此修正后保存。</p>
            </div>
          </div>
          <div v-if="upload.main_transformer_parse_error" class="review-alert review-alert-warning">
            {{ upload.main_transformer_parse_error }}
          </div>
          <div class="review-table-wrap station-110-table-wrap">
            <table class="review-table review-substation-table station-110-preview-table">
              <thead>
                <tr>
                  <th>主变</th>
                  <th>所属线路</th>
                  <th>电流(A)</th>
                  <th>负载(KW)</th>
                  <th>负载率</th>
                  <th>油温</th>
                  <th>档位</th>
                  <th>GIS压力</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="(row, rowIndex) in mainTransformerRows" :key="row.transformer_name">
                  <th>
                    {{ row.transformer_name }}
                    <div v-if="row.missing_fields && row.missing_fields.length" class="review-inline-warning">
                      缺：{{ row.missing_fields.join("、") }}
                    </div>
                  </th>
                  <td>
                    <input class="review-input review-compact-input" :value="row.line_name" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateMainTransformerCell(rowIndex, 'line_name', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.current_a" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateMainTransformerCell(rowIndex, 'current_a', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.load_kw" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateMainTransformerCell(rowIndex, 'load_kw', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.load_rate" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateMainTransformerCell(rowIndex, 'load_rate', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.oil_temp" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateMainTransformerCell(rowIndex, 'oil_temp', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.tap_position" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateMainTransformerCell(rowIndex, 'tap_position', $event.target.value)" />
                  </td>
                  <td>
                    <input class="review-input review-compact-input" :value="row.gis_status" :disabled="savingParsedRows || parsing || uploading || retrying" @input="updateMainTransformerCell(rowIndex, 'gis_status', $event.target.value)" />
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </article>
      </section>
    </template>
  </div>
`;

const STATION_H_OPERATING_GROUPS = [
  { title: "室外温度", fields: [
    { cell: "B6", label: "干球温度（℃）" },
    { cell: "G6", label: "湿球温度（℃）" },
  ] },
  { title: "UPS", fields: [
    { cell: "B7", label: "UPS-1 负载率（%）", min: 0, max: 100 },
    { cell: "B8", label: "UPS-2 负载率（%）", min: 0, max: 100 },
    { cell: "B9", label: "蓄电池最短后备时间（min）", min: 0 },
  ] },
  ...[["配电室CRAC-01", "G"], ["电池室CRAC-01", "H"]].map(([title, column]) => ({
    title, fields: [
      { cell: column + "8", label: "回风温度（℃）", allowSlash: true },
      { cell: column + "9", label: "回风湿度（%）", min: 0, max: 100, allowSlash: true },
    ],
  })),
];
const STATION_H_OPERATING_FIELDS = STATION_H_OPERATING_GROUPS.flatMap((group) => group.fields);
const STATION_H_DECIMAL_RE = /^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$/;
const stationHReadingText = (value) => value == null ? "" : String(value).trim();

const HANDOVER_REVIEW_STATION_H_TEMPLATE = `
  <div class="review-shell station-h-review-shell">
    <header class="review-header review-header-sticky">
      <div class="review-header-main">
        <div class="review-header-copy">
          <h1 class="review-title">H楼</h1>
          <p class="review-subtitle">{{ batchText }}</p>
        </div>
        <div class="review-header-actions">
          <button class="btn btn-secondary btn-mini" type="button" :disabled="loading || saving || signatureRefreshing || printing || attachmentUploading || operatingSaving" @click="refreshStatus">刷新页面</button>
          <button class="btn btn-secondary btn-mini" type="button" :disabled="loading || saving || signatureRefreshing || printing || attachmentUploading" @click="refreshSignatures">
            {{ signatureRefreshing ? "刷新中..." : "刷新签名" }}
          </button>
          <button class="btn btn-secondary btn-mini" type="button" :disabled="loading || saving || signatureRefreshing || printing || attachmentUploading || !canPrintDutyFocus" :title="dutyFocusPrintReason" @click="printDutyFocus">
            {{ printing ? "准备打印..." : "打印值班关注点" }}
          </button>
          <button class="btn btn-secondary btn-mini" type="button" :disabled="loading || saving || signatureRefreshing || printing || attachmentUploading" title="按当前保存内容生成排好版的交接班日志并调用打印" @click="printHandoverLog">
            {{ printing ? "准备打印..." : "打印交接班日志" }}
          </button>
          <button class="btn btn-secondary btn-mini" type="button" :disabled="loading || saving || signatureRefreshing || printing || attachmentUploading" @click="saveSelection">
            {{ saving ? "保存中..." : "保存全部" }}
          </button>
          <button class="btn btn-primary btn-mini" type="button" :disabled="!canUploadAttachment" @click="uploadStationHAttachment">
            {{ attachmentUploading ? "正在生成并上传..." : "生成并上传多维表" }}
          </button>
        </div>
      </div>
      <div class="review-meta-row review-meta-row-rich">
        <span>当前批次：{{ state.batch.batch_key || "-" }}</span>
        <span>保存状态：{{ state.saved ? "已保存" : "未保存" }}</span>
        <span v-if="state.selection.updated_at">更新时间：{{ state.selection.updated_at }}</span>
        <span v-if="state.duty_focus.signature_directory.refreshed_at">签名刷新：{{ state.duty_focus.signature_directory.refreshed_at }}</span>
        <a v-if="attachmentRecordUrl" :href="attachmentRecordUrl" target="_blank" rel="noopener noreferrer">查看班次附件记录</a>
      </div>
      <div v-if="statusText" class="review-status-line review-status-info">{{ statusText }}</div>
      <div v-if="errorText" class="review-status-line review-status-danger">{{ errorText }}</div>
    </header>

    <section class="review-current-view-section">
      <article class="review-card">
        <div class="review-card-head"><h2>批次</h2></div>
        <div class="review-fixed-fields review-current-view-fields">
          <label class="review-field">
            <span class="review-field-label">日期</span>
            <input class="review-input" type="date" v-model="dutyDate" :disabled="loading || saving || attachmentUploading || operatingSaving" @change="onDutyChange" />
          </label>
          <label class="review-field">
            <span class="review-field-label">班次</span>
            <select class="review-input" v-model="dutyShift" :disabled="loading || saving || attachmentUploading || operatingSaving" @change="onDutyChange">
              <option value="day">白班</option>
              <option value="night">夜班</option>
            </select>
          </label>
        </div>
      </article>
    </section>

    <section v-if="loading" class="review-empty-card">正在加载H楼人员选择...</section>
    <section v-else class="review-shared-grid station-h-review-grid">
      <article class="review-card station-h-person-card">
        <div class="review-card-head"><h2>值班人员</h2></div>
        <label class="review-field review-field-wide">
          <span class="review-field-label">交班/值班人员</span>
          <input class="review-input" v-model="form.current_people_text" :disabled="saving" placeholder="输入或点击下方人员" />
        </label>
        <div class="person-chip-row station-h-chip-row" v-if="state.options.current_people.length">
          <button
            v-for="item in state.options.current_people"
            :key="'station-h-current-' + item.name"
            type="button"
            class="person-chip"
            :class="{ 'is-active': hasName(form.current_people_text, item.name) }"
            :disabled="saving"
            @click="togglePerson('current_people_text', item.name)"
          >{{ item.label || item.name }}</button>
        </div>
        <div v-else class="person-picker-hint">暂无候选人员，可直接输入姓名后保存。</div>
        <small class="person-picker-hint">{{ state.rules.duty_people || "首次填写后，下个同班组自动复用。" }}</small>
      </article>

      <article class="review-card station-h-person-card">
        <div class="review-card-head"><h2>接班人员</h2></div>
        <label class="review-field review-field-wide">
          <span class="review-field-label">接班人员</span>
          <input class="review-input" v-model="form.next_people_text" :disabled="saving" placeholder="输入或点击下方人员" />
        </label>
        <div class="person-chip-row station-h-chip-row" v-if="state.options.next_people.length">
          <button
            v-for="item in state.options.next_people"
            :key="'station-h-next-' + item.name"
            type="button"
            class="person-chip"
            :class="{ 'is-active': hasName(form.next_people_text, item.name) }"
            :disabled="saving"
            @click="togglePerson('next_people_text', item.name)"
          >{{ item.label || item.name }}</button>
        </div>
        <div v-else class="person-picker-hint">暂无候选人员，可直接输入姓名后保存。</div>
        <small class="person-picker-hint">保存后写入H楼交接班班次附件多维记录接班区域。</small>
      </article>

      <article class="review-card station-h-person-card station-h-person-card-wide">
        <div class="review-card-head"><h2>长白岗人员</h2></div>
        <label class="review-field review-field-wide">
          <span class="review-field-label">长白岗</span>
          <input class="review-input" v-model="form.long_day_people_text" :disabled="saving" placeholder="不上班时留空" />
        </label>
        <div class="person-chip-row station-h-chip-row">
          <button
            v-for="item in state.options.long_day_people"
            :key="'station-h-long-day-' + item.name"
            type="button"
            class="person-chip station-h-role-chip"
            :class="{ 'is-active': hasName(form.long_day_people_text, item.name) }"
            :disabled="saving"
            :title="item.role"
            @click="togglePerson('long_day_people_text', item.name)"
          >{{ item.name }}<span v-if="item.role"> · {{ item.role }}</span></button>
        </div>
        <small class="person-picker-hint">{{ state.rules.long_day_people || "默认复用上一班组保存的长白岗；不上班时清空后保存。" }}</small>
      </article>
    </section>

    <section v-if="!loading" class="review-current-view-section">
      <article class="review-card">
        <div class="review-card-head">
          <h2>运行信息交接</h2>
          <div class="review-inline-actions">
            <span class="person-picker-hint" role="status">{{ operatingSaving ? "正在保存…" : operatingDirty ? "有未保存修改" : "无待保存修改" }}</span>
            <button v-if="operatingSaveError" type="button" class="btn btn-secondary btn-mini" :disabled="operatingSaving || attachmentUploading" @click="saveOperatingReadings">重试保存</button>
          </div>
        </div>
        <div v-if="operatingLoadError || operatingSaveError" class="review-status-line review-status-danger" role="alert">{{ operatingLoadError || operatingSaveError }}</div>
        <div class="station-h-operating-grid">
          <div v-for="group in operatingGroups" :key="group.title" class="station-h-operating-group">
            <h3>{{ group.title }}</h3>
            <label v-for="field in group.fields" :key="field.cell" class="review-field">
              <span class="review-field-label">{{ field.label }}</span>
              <input class="review-input" :type="field.allowSlash ? 'text' : 'number'" step="any" :min="field.min" :max="field.max"
                :placeholder="field.allowSlash ? '数值或 /' : undefined"
                :value="operatingValues[field.cell]" :disabled="!state.batch.batch_key || !!operatingLoadError || attachmentUploading"
                @input="setOperatingReading(field.cell, $event)" @change="saveOperatingReadings" />
            </label>
          </div>
        </div>
        <small class="person-picker-hint">室外温度手改仅用于本班 H 楼成品，清空后恢复共享值。UPS 和回风数据沿用至后续班次。</small>
      </article>
    </section>

    <section v-if="!loading" class="review-current-view-section">
      <article class="review-card">
        <div class="review-card-head">
          <h2>培训管理</h2>
          <div class="review-inline-actions">
            <button type="button" class="btn btn-secondary btn-mini" :disabled="sectionEditingDisabled" @click="addTrainingRow" title="新增培训">新增一行</button>
            <button type="button" class="btn btn-secondary btn-mini" :disabled="saving || trainingRefreshing || attachmentUploading" @click="refreshTraining">{{ trainingRefreshing ? '刷新中...' : '刷新' }}</button>
          </div>
        </div>
        <div class="review-table-wrap">
          <table class="review-table">
            <thead><tr><th v-for="column in trainingColumns" :key="column.key">{{ column.label }}</th><th class="review-col-action">操作</th></tr></thead>
            <tbody><tr v-for="(row, rowIndex) in form.training_rows" :key="row.row_id">
              <td v-for="column in trainingColumns" :key="column.key">
                <textarea class="review-cell-input" rows="1" v-model="row.cells[column.key]" :aria-label="column.label" :disabled="sectionEditingDisabled"></textarea>
                <details v-if="isSectionPersonColumn(column)" class="person-picker-details" @toggle="$event.target.open && loadSectionPeople()">
                  <summary>选择人名</summary>
                  <div class="person-chip-row">
                    <button v-for="person in sectionPeople" :key="person" type="button" class="person-chip"
                      :class="{ 'is-active': sectionPersonActive(row, column.key, person) }"
                      :disabled="sectionEditingDisabled" @click="toggleSectionPerson(row, column.key, person)">{{ person }}</button>
                  </div>
                  <small v-if="sectionPeopleLoading" class="person-picker-hint">正在读取工程师目录...</small>
                  <small v-else-if="sectionPeopleError" class="person-picker-hint tone-danger">{{ sectionPeopleError }}</small>
                </details>
              </td>
              <td class="review-col-action"><button type="button" class="btn btn-danger btn-mini" :disabled="sectionEditingDisabled" @click="form.training_rows.splice(rowIndex, 1)">删除</button></td>
            </tr></tbody>
          </table>
          <p v-if="!form.training_rows.length" class="review-empty">暂无培训记录</p>
        </div>
      </article>
    </section>

    <section v-if="!loading && state.section_schema.length" class="review-current-view-section station-h-sections-area">
      <article v-for="section in state.section_schema" :key="section.name" class="review-card station-h-section-card">
        <div class="review-card-head">
          <h2>{{ section.name }}</h2>
          <div class="review-inline-actions">
            <details v-if="section.columns.some(isSectionPersonColumn)" class="person-fill-toolbar" @toggle="$event.target.open && loadSectionPeople()">
              <summary>批量填人</summary>
              <div class="person-fill-panel">
                <select class="review-person-select" multiple v-model="selectedSectionPeople[section.name]"
                  :aria-label="section.name + ' 批量选择人名'" :disabled="sectionEditingDisabled || !sectionPeople.length">
                  <option v-for="person in sectionPeople" :key="person" :value="person">{{ person }}</option>
                </select>
                <button class="btn btn-secondary btn-mini" type="button"
                  :disabled="sectionEditingDisabled || !selectedSectionPeople[section.name]?.length" @click="fillSectionPeople(section)">填入本分类</button>
              </div>
              <small v-if="sectionPeopleLoading" class="person-picker-hint">正在读取工程师目录...</small>
              <small v-else-if="sectionPeopleError" class="person-picker-hint tone-danger">{{ sectionPeopleError }}</small>
            </details>
            <button class="btn btn-secondary btn-mini" type="button" :disabled="sectionEditingDisabled" @click="addSectionRow(section)">新增一行</button>
          </div>
        </div>
        <div class="review-table-wrap">
          <table class="review-table">
            <thead><tr><th class="review-col-index">序号</th><th v-for="column in section.columns" :key="column.key">{{ column.label || column.key }}</th><th class="review-col-action">操作</th></tr></thead>
            <tbody>
              <tr v-for="(row, rowIndex) in (form.sections[section.name] || [])" :key="rowIndex">
                <td class="review-col-index">{{ rowIndex + 1 }}</td>
                <td v-for="column in section.columns" :key="column.key">
                  <textarea class="review-cell-input" rows="1" v-model="row.cells[column.key]"
                    :placeholder="section.name === '三、注意事项交接' && column.key === 'H' && hasAttentionDescription(row) ? defaultAttentionExecutor : ''"
                    :aria-label="section.name + ' 第' + (rowIndex + 1) + '行 ' + (column.label || column.key)"
                    :disabled="sectionEditingDisabled"></textarea>
                  <details v-if="isSectionPersonColumn(column)" class="person-picker-details" @toggle="$event.target.open && loadSectionPeople()">
                    <summary>选择人名</summary>
                    <div class="person-chip-row">
                      <button v-for="person in sectionPeople" :key="person" type="button" class="person-chip"
                        :class="{ 'is-active': sectionPersonActive(row, column.key, person) }"
                        :disabled="sectionEditingDisabled" @click="toggleSectionPerson(row, column.key, person)">{{ person }}</button>
                    </div>
                    <small v-if="sectionPeopleLoading" class="person-picker-hint">正在读取工程师目录...</small>
                    <small v-else-if="sectionPeopleError" class="person-picker-hint tone-danger">{{ sectionPeopleError }}</small>
                  </details>
                </td>
                <td class="review-col-action"><button type="button" class="btn btn-danger btn-mini" :disabled="sectionEditingDisabled" @click="removeSectionRow(section.name, rowIndex)">删除</button></td>
              </tr>
            </tbody>
          </table>
          <p v-if="!form.sections[section.name]?.length" class="review-empty">暂无记录</p>
        </div>
      </article>
    </section>

    <section v-if="!loading" class="review-current-view-section station-h-duty-focus-section">
      <article class="review-card station-h-duty-focus-card">
        <div class="review-card-head station-h-duty-focus-head">
          <div>
            <h2>值班关注点</h2>
            <p class="review-card-subtitle">制冷单元、巡检确认和签名将写入原始模板后打印。</p>
          </div>
          <span class="review-status-pill" :class="canPrintDutyFocus ? 'is-success' : 'is-warning'">
            {{ canPrintDutyFocus ? "签名齐全" : dutyFocusPrintReason }}
          </span>
        </div>

        <div class="station-h-focus-context">
          <span>B3：{{ form.duty_focus.date_text || dutyDate || "-" }}</span>
          <span>C3：{{ (form.duty_focus.shift || dutyShift) === "night" ? "夜班" : "白班" }}</span>
          <span v-if="form.duty_focus.auto_source.mode_observed_at">制冷参数更新：{{ form.duty_focus.auto_source.mode_observed_at }}</span>
        </div>

        <div class="review-table-wrap station-h-focus-table-wrap">
          <table class="review-table station-h-focus-table">
            <thead>
              <tr>
                <th>楼栋</th>
                <th v-for="unit in 6" :key="'focus-unit-head-' + unit">{{ unit }}#制冷单元</th>
                <th>切换说明</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="row in form.duty_focus.rows" :key="'focus-building-' + row.building">
                <th>{{ row.building }}</th>
                <td v-for="unit in 6" :key="row.building + '-focus-unit-' + unit">
                  <select class="review-input review-compact-input station-h-mode-select" v-model="row.modes[String(unit)]" :disabled="saving || printing">
                    <option v-for="mode in form.duty_focus.mode_options" :key="row.building + '-' + unit + '-' + mode" :value="mode">{{ mode }}</option>
                  </select>
                </td>
                <td>
                  <input class="review-input review-compact-input station-h-change-input" v-model="row.change_note" :disabled="saving || printing" placeholder="无" />
                </td>
              </tr>
            </tbody>
          </table>
        </div>

        <div class="station-h-signature-grid">
          <div class="review-field">
            <span class="review-field-label">交班确认人签名（E3）</span>
            <div class="station-h-signature-picker" @focusout="closeSignaturePickerOnBlur('handover', $event)">
              <div class="station-h-signature-search" :class="{ 'is-open': signaturePickerOpen.handover }">
                <input
                  class="review-input"
                  type="search"
                  v-model="signatureSearch.handover"
                  :disabled="saving || printing || signatureRefreshing"
                  placeholder="输入姓名、工号、楼栋或岗位"
                  autocomplete="off"
                  spellcheck="false"
                  role="combobox"
                  aria-label="搜索交班确认人签名"
                  aria-controls="handover-signature-options"
                  aria-autocomplete="list"
                  :aria-expanded="signaturePickerOpen.handover ? 'true' : 'false'"
                  :aria-activedescendant="signaturePickerOpen.handover && filteredDutyFocusSignaturePeople('handover').length ? 'handover-signature-option-' + signaturePickerActive.handover : undefined"
                  @focus="openSignaturePicker('handover')"
                  @input="onSignatureSearchInput('handover')"
                  @keydown.down.prevent="moveSignaturePickerActive('handover', 1)"
                  @keydown.up.prevent="moveSignaturePickerActive('handover', -1)"
                  @keydown.enter.prevent="selectActiveDutyFocusSignature('handover')"
                  @keydown.esc.prevent="closeSignaturePicker('handover')"
                />
                <button
                  v-if="selectedDutyFocusSignaturePerson('handover') || signatureSearch.handover"
                  class="station-h-signature-clear"
                  type="button"
                  :disabled="saving || printing || signatureRefreshing"
                  title="清除交班签名选择"
                  aria-label="清除交班签名选择"
                  @click="clearDutyFocusSignature('handover')"
                >×</button>
                <span class="station-h-signature-count">{{ filteredDutyFocusSignaturePeople('handover').length }}/{{ availableDutyFocusSignaturePeople.length }}</span>
              </div>
              <div v-if="signaturePickerOpen.handover" id="handover-signature-options" class="station-h-signature-options" role="listbox" aria-label="交班确认人可用签名">
                <button
                  v-for="(person, index) in filteredDutyFocusSignaturePeople('handover')"
                  :key="'handover-signature-' + person.selection_id"
                  :id="'handover-signature-option-' + index"
                  class="station-h-signature-option"
                  :class="{ 'is-active': signaturePickerActive.handover === index, 'is-selected': form.duty_focus.signatures.handover.selection_id === person.selection_id }"
                  type="button"
                  role="option"
                  :aria-selected="form.duty_focus.signatures.handover.selection_id === person.selection_id ? 'true' : 'false'"
                  @mouseenter="setSignaturePickerActive('handover', index)"
                  @mousedown.prevent
                  @click="selectDutyFocusSignature('handover', person)"
                >
                  <span class="station-h-signature-option-main"><strong>{{ person.name }}</strong><small>{{ signaturePersonMeta(person) }}</small></span>
                  <span class="station-h-signature-source">{{ person.source_label }}</span>
                </button>
                <div v-if="!filteredDutyFocusSignaturePeople('handover').length" class="station-h-signature-empty">没有匹配的可用签名，请修改关键词或刷新签名。</div>
              </div>
            </div>
            <div v-if="selectedDutyFocusSignaturePerson('handover')" class="station-h-signature-selected">
              <span><strong>{{ selectedDutyFocusSignaturePerson('handover').name }}</strong><small>{{ signaturePersonMeta(selectedDutyFocusSignaturePerson('handover')) }}</small></span>
              <em>已选择</em>
            </div>
            <div class="station-h-signature-preview">
              <span v-if="signaturePreviewLoading.handover">正在加载签名...</span>
              <img v-else-if="signaturePreviewUrls.handover" :src="signaturePreviewUrls.handover" alt="交班确认人签名预览" />
              <span v-else>{{ signaturePreviewErrors.handover || "选择后显示签名预览" }}</span>
            </div>
          </div>
          <div class="review-field">
            <span class="review-field-label">接班确认人签名（H3）</span>
            <div class="station-h-signature-picker" @focusout="closeSignaturePickerOnBlur('takeover', $event)">
              <div class="station-h-signature-search" :class="{ 'is-open': signaturePickerOpen.takeover }">
                <input
                  class="review-input"
                  type="search"
                  v-model="signatureSearch.takeover"
                  :disabled="saving || printing || signatureRefreshing"
                  placeholder="输入姓名、工号、楼栋或岗位"
                  autocomplete="off"
                  spellcheck="false"
                  role="combobox"
                  aria-label="搜索接班确认人签名"
                  aria-controls="takeover-signature-options"
                  aria-autocomplete="list"
                  :aria-expanded="signaturePickerOpen.takeover ? 'true' : 'false'"
                  :aria-activedescendant="signaturePickerOpen.takeover && filteredDutyFocusSignaturePeople('takeover').length ? 'takeover-signature-option-' + signaturePickerActive.takeover : undefined"
                  @focus="openSignaturePicker('takeover')"
                  @input="onSignatureSearchInput('takeover')"
                  @keydown.down.prevent="moveSignaturePickerActive('takeover', 1)"
                  @keydown.up.prevent="moveSignaturePickerActive('takeover', -1)"
                  @keydown.enter.prevent="selectActiveDutyFocusSignature('takeover')"
                  @keydown.esc.prevent="closeSignaturePicker('takeover')"
                />
                <button
                  v-if="selectedDutyFocusSignaturePerson('takeover') || signatureSearch.takeover"
                  class="station-h-signature-clear"
                  type="button"
                  :disabled="saving || printing || signatureRefreshing"
                  title="清除接班签名选择"
                  aria-label="清除接班签名选择"
                  @click="clearDutyFocusSignature('takeover')"
                >×</button>
                <span class="station-h-signature-count">{{ filteredDutyFocusSignaturePeople('takeover').length }}/{{ availableDutyFocusSignaturePeople.length }}</span>
              </div>
              <div v-if="signaturePickerOpen.takeover" id="takeover-signature-options" class="station-h-signature-options" role="listbox" aria-label="接班确认人可用签名">
                <button
                  v-for="(person, index) in filteredDutyFocusSignaturePeople('takeover')"
                  :key="'takeover-signature-' + person.selection_id"
                  :id="'takeover-signature-option-' + index"
                  class="station-h-signature-option"
                  :class="{ 'is-active': signaturePickerActive.takeover === index, 'is-selected': form.duty_focus.signatures.takeover.selection_id === person.selection_id }"
                  type="button"
                  role="option"
                  :aria-selected="form.duty_focus.signatures.takeover.selection_id === person.selection_id ? 'true' : 'false'"
                  @mouseenter="setSignaturePickerActive('takeover', index)"
                  @mousedown.prevent
                  @click="selectDutyFocusSignature('takeover', person)"
                >
                  <span class="station-h-signature-option-main"><strong>{{ person.name }}</strong><small>{{ signaturePersonMeta(person) }}</small></span>
                  <span class="station-h-signature-source">{{ person.source_label }}</span>
                </button>
                <div v-if="!filteredDutyFocusSignaturePeople('takeover').length" class="station-h-signature-empty">没有匹配的可用签名，请修改关键词或刷新签名。</div>
              </div>
            </div>
            <div v-if="selectedDutyFocusSignaturePerson('takeover')" class="station-h-signature-selected">
              <span><strong>{{ selectedDutyFocusSignaturePerson('takeover').name }}</strong><small>{{ signaturePersonMeta(selectedDutyFocusSignaturePerson('takeover')) }}</small></span>
              <em>已选择</em>
            </div>
            <div class="station-h-signature-preview">
              <span v-if="signaturePreviewLoading.takeover">正在加载签名...</span>
              <img v-else-if="signaturePreviewUrls.takeover" :src="signaturePreviewUrls.takeover" alt="接班确认人签名预览" />
              <span v-else>{{ signaturePreviewErrors.takeover || "选择后显示签名预览" }}</span>
            </div>
          </div>
        </div>
        <p v-if="state.duty_focus.signature_directory.error" class="review-inline-warning">{{ state.duty_focus.signature_directory.error }}</p>

        <div class="station-h-check-grid">
          <label v-for="item in form.duty_focus.check_items" :key="'focus-check-' + item.row" class="station-h-check-item">
            <span><strong>{{ item.cell }}</strong>{{ item.label }}</span>
            <input class="review-input review-compact-input" v-model="form.duty_focus.checks[String(item.row)]" :disabled="saving || printing" :placeholder="item.row === 19 ? '如 27.7℃/25.8℃' : '√'" />
          </label>
        </div>

        <section class="station-h-focus-preview" aria-label="值班关注点成品图片">
          <div class="station-h-focus-preview-head">
            <div>
              <h3>签名后表格图片</h3>
              <p v-if="state.duty_focus.image_status.generated_at">生成时间：{{ state.duty_focus.image_status.generated_at }}</p>
            </div>
            <div class="station-h-focus-preview-actions">
              <span class="review-status-pill" :class="dutyFocusImageNeedsRefresh ? 'is-warning' : 'is-success'">
                {{ dutyFocusImageStatusText }}
              </span>
              <button
                class="btn btn-secondary btn-mini"
                type="button"
                :disabled="saving || printing || dutyFocusImageLoading || attachmentUploading || !canPrintDutyFocus"
                :title="canPrintDutyFocus ? '' : dutyFocusPrintReason"
                @click="regenerateDutyFocusImage"
              >{{ dutyFocusImageLoading ? "生成中..." : "重新生成图片" }}</button>
              <button
                class="btn btn-primary btn-mini"
                type="button"
                :disabled="saving || printing || dutyFocusImageLoading || attachmentUploading || !canPrintDutyFocus"
                :title="canPrintDutyFocus ? '使用当前成品图片直接打印' : dutyFocusPrintReason"
                @click="printDutyFocus"
              >{{ printing ? "准备打印..." : "直接打印" }}</button>
            </div>
          </div>
          <div class="station-h-focus-preview-canvas">
            <div v-if="dutyFocusImageLoading && !dutyFocusImageUrl" class="review-empty-card">正在生成签名后的表格图片...</div>
            <img v-else-if="dutyFocusImageUrl" :src="dutyFocusImageUrl" alt="填入数据和签名后的值班关注点表格" />
            <div v-else class="review-empty-card">暂无成品图片</div>
          </div>
          <p v-if="dutyFocusImageError" class="review-inline-warning">{{ dutyFocusImageError }}</p>
        </section>
      </article>
    </section>
  </div>
`;

function normalizeOutdoorTemperatureBlock(raw = {}) {
  const rawCells = raw?.cells && typeof raw.cells === "object" ? raw.cells : {};
  const cells = {};
  OUTDOOR_TEMPERATURE_CELLS.forEach((cell) => {
    cells[cell] = String(rawCells[cell] ?? "");
  });
  return {
    block_id: "outdoor_temperature",
    batch_key: String(raw?.batch_key || "").trim(),
    revision: Number.parseInt(String(raw?.revision || 0), 10) || 0,
    updated_at: String(raw?.updated_at || "").trim(),
    updated_by_building: String(raw?.updated_by_building || "").trim(),
    updated_by_client: String(raw?.updated_by_client || "").trim(),
    cells,
    fields: OUTDOOR_TEMPERATURE_CELLS.map((cell) => ({
      cell,
      label: cell === "B7" ? "室外干球温度" : "室外湿球温度",
      value: cells[cell],
    })),
  };
}

function applyOutdoorTemperatureCellsToDocument(document, cells = {}) {
  if (!document || typeof document !== "object" || !Array.isArray(document.fixed_blocks)) return false;
  let changed = false;
  document.fixed_blocks.forEach((block) => {
    if (!block || typeof block !== "object" || !Array.isArray(block.fields)) return;
    block.fields.forEach((field) => {
      if (!field || typeof field !== "object") return;
      const cell = String(field.cell || "").trim().toUpperCase();
      if (!OUTDOOR_TEMPERATURE_CELLS.includes(cell)) return;
      const nextValue = String(cells[cell] ?? "");
      if (String(field.value ?? "") !== nextValue) {
        field.value = nextValue;
        changed = true;
      }
    });
  });
  return changed;
}

function normalizeSubstation110kvBlock(raw = {}) {
  const sourceRows = Array.isArray(raw?.rows) ? raw.rows : [];
  const byId = new Map();
  const byLabel = new Map();
  sourceRows.forEach((row) => {
    if (!row || typeof row !== "object") return;
    const rowId = String(row.row_id || "").trim();
    const label = String(row.label || "").trim();
    if (rowId) byId.set(rowId, row);
    if (label) byLabel.set(label, row);
  });
  return {
    block_id: "substation_110kv",
    batch_key: String(raw?.batch_key || "").trim(),
    revision: Number.parseInt(String(raw?.revision || 0), 10) || 0,
    updated_at: String(raw?.updated_at || "").trim(),
    updated_by_building: String(raw?.updated_by_building || "").trim(),
    updated_by_client: String(raw?.updated_by_client || "").trim(),
    columns: [
      { key: "line_voltage", label: "线电压" },
      { key: "current", label: "电流/输出电流" },
      { key: "power_kw", label: "当前功率KW" },
      { key: "power_factor", label: "功率因数" },
      { key: "load_rate", label: "负载率" },
    ],
    rows: SUBSTATION_110KV_ROWS.map((base) => {
      const source = byId.get(base.row_id) || byLabel.get(base.label) || {};
      const row = { ...base };
      SUBSTATION_110KV_VALUE_KEYS.forEach((key) => {
        row[key] = String(source[key] ?? "");
      });
      return row;
    }),
  };
}

function normalizeStation110ParsedRows(rows = []) {
  return normalizeSubstation110kvBlock({ rows: Array.isArray(rows) ? rows : [] }).rows;
}

function normalizeStation110MainTransformerRows(rows = []) {
  const sourceRows = Array.isArray(rows) ? rows : [];
  const byName = new Map();
  sourceRows.forEach((row) => {
    if (!row || typeof row !== "object") return;
    const name = String(row.transformer_name || "").trim();
    if (name) byName.set(name, row);
  });
  return STATION_110_MAIN_TRANSFORMER_ROWS.map((base) => {
    const source = byName.get(base.transformer_name) || {};
    const row = {
      transformer_name: base.transformer_name,
      line_name: String(source.line_name || base.line_name || "").trim(),
      current_a: String(source.current_a ?? ""),
      load_kw: String(source.load_kw ?? ""),
      load_rate: String(source.load_rate ?? ""),
      oil_temp: String(source.oil_temp ?? ""),
      tap_position: String(source.tap_position ?? ""),
      gis_status: String(source.gis_status ?? ""),
      missing_fields: Array.isArray(source.missing_fields) ? source.missing_fields : [],
    };
    if (!row.line_name) row.line_name = base.line_name;
    return row;
  });
}

function normalizeSectionColumn(column, index, fallbackHeader = "") {
  const key = String(column?.key || "").trim().toUpperCase() || FALLBACK_COLUMN_LETTERS[index] || `COL_${index}`;
  const sourceCols = Array.isArray(column?.source_cols)
    ? column.source_cols.map((item) => String(item || "").trim().toUpperCase()).filter(Boolean)
    : [];
  return {
    key,
    label: String(column?.label || fallbackHeader || key).trim() || key,
    source_cols: sourceCols.length ? sourceCols : [key],
    span: Math.max(1, Number.parseInt(column?.span ?? sourceCols.length ?? 1, 10) || 1),
  };
}

function resolveSectionColumns(section) {
  if (Array.isArray(section?.columns) && section.columns.length) {
    return section.columns.map((column, index) =>
      normalizeSectionColumn(column, index, Array.isArray(section?.header) ? section.header[index] : ""),
    );
  }

  const header = Array.isArray(section?.header) ? section.header : [];
  return FALLBACK_COLUMN_LETTERS.map((column, index) =>
    normalizeSectionColumn(
      {
        key: column,
        label: header[index] || column,
        source_cols: [column],
        span: 1,
      },
      index,
      header[index] || column,
    ),
  );
}

function hasSectionRowContent(row, columns) {
  if (!row || !row.cells || !Array.isArray(columns)) return false;
  return columns.some((column) => {
    const text = String(row.cells[column.key] || "").trim();
    return Boolean(text && text !== "/");
  });
}

function blankRow(columns) {
  const cells = {};
  for (const column of columns || []) {
    cells[column.key] = "";
  }
  return {
    row_id: `tmp_${Date.now()}_${Math.random().toString(16).slice(2)}`,
    cells,
    is_placeholder_row: true,
  };
}

function normalizeSectionRow(row, columns) {
  const cells = {};
  const rawCells = row?.cells && typeof row.cells === "object" ? row.cells : {};
  for (const column of columns || []) {
    cells[column.key] = String(rawCells[column.key] ?? "");
  }
  const normalizedRow = {
    row_id: String(row?.row_id || `row_${Date.now()}_${Math.random().toString(16).slice(2)}`),
    cells,
    is_placeholder_row: Boolean(row?.is_placeholder_row),
  };
  normalizedRow.is_placeholder_row = !hasSectionRowContent(normalizedRow, columns);
  return normalizedRow;
}

function normalizeSection(section) {
  const columns = resolveSectionColumns(section);
  const rows = Array.isArray(section?.rows) ? section.rows.map((row) => normalizeSectionRow(row, columns)) : [];
  const contentRows = rows.filter((row) => hasSectionRowContent(row, columns));
  return {
    name: String(section?.name || "未命名分类"),
    columns,
    header: columns.map((column) => column.label || column.key),
    rows: contentRows.length ? contentRows : [blankRow(columns)],
  };
}

function compactDocumentSectionRows(document) {
  if (!document || typeof document !== "object" || !Array.isArray(document.sections)) {
    return document;
  }
  document.sections.forEach((section) => {
    if (!section || typeof section !== "object") return;
    const columns = resolveSectionColumns(section);
    const rows = Array.isArray(section.rows)
      ? section.rows.map((row) => normalizeSectionRow(row, columns))
      : [];
    const contentRows = rows.filter((row) => hasSectionRowContent(row, columns));
    section.columns = columns;
    section.header = columns.map((column) => column.label || column.key);
    section.rows = contentRows.length ? contentRows : [blankRow(columns)];
  });
  return document;
}

function normalizeFooterInventoryColumn(column, index) {
  const fallback = DEFAULT_FOOTER_INVENTORY_COLUMNS[index] || DEFAULT_FOOTER_INVENTORY_COLUMNS[0];
  const key = String(column?.key || fallback.key || "").trim().toUpperCase();
  const sourceCols = Array.isArray(column?.source_cols)
    ? column.source_cols.map((item) => String(item || "").trim().toUpperCase()).filter(Boolean)
    : fallback.source_cols;
  return {
    key,
    label: String(column?.label || fallback.label || key),
    source_cols: sourceCols.length ? sourceCols : [key],
    span: Math.max(1, Number.parseInt(column?.span ?? sourceCols.length ?? fallback.span ?? 1, 10) || 1),
  };
}

function footerRowHasContent(row, columns) {
  if (!row || !row.cells || !Array.isArray(columns)) return false;
  return columns.some((column) => String(row.cells[column.key] || "").trim());
}

function blankFooterInventoryRow(columns) {
  const cells = {};
  for (const column of columns || []) {
    cells[column.key] = "";
  }
  return {
    row_id: `inventory_${Date.now()}_${Math.random().toString(16).slice(2)}`,
    cells,
    is_placeholder_row: true,
  };
}

function blankFooterInventoryRowWithDefaults(columns, defaultCells = {}) {
  const cells = {};
  for (const column of columns || []) {
    cells[column.key] = String(defaultCells?.[column.key] ?? "");
  }
  const row = {
    row_id: `inventory_${Date.now()}_${Math.random().toString(16).slice(2)}`,
    cells,
    is_placeholder_row: true,
  };
  row.is_placeholder_row = !footerRowHasContent(row, columns);
  return row;
}

function resolveFooterAutoFillCells(block) {
  if (!block || block.type !== "inventory_table" || !Array.isArray(block.rows)) {
    return {};
  }

  for (let index = block.rows.length - 1; index >= 0; index -= 1) {
    const row = block.rows[index];
    const checker = String(row?.cells?.H ?? "").trim();
    if (checker) {
      return { H: checker };
    }
  }

  return {
    H: "",
  };
}

function normalizeFooterInventoryRow(row, columns) {
  const rawCells = row?.cells && typeof row.cells === "object" ? row.cells : {};
  const cells = {};
  for (const column of columns || []) {
    cells[column.key] = String(rawCells[column.key] ?? "");
  }
  const normalizedRow = {
    row_id: String(row?.row_id || `inventory_row_${Date.now()}_${Math.random().toString(16).slice(2)}`),
    cells,
    is_placeholder_row: Boolean(row?.is_placeholder_row),
  };
  normalizedRow.is_placeholder_row = !footerRowHasContent(normalizedRow, columns);
  return normalizedRow;
}

function normalizeReadonlyFooterBlock(block, index) {
  return {
    id: String(block?.id || `footer_${index}`),
    type: "readonly_grid",
    title: String(block?.title || "底部交接信息"),
    rows: Array.isArray(block?.rows)
      ? block.rows.map((row, rowIndex) => ({
          row_key: String(row?.row_key || `footer_row_${rowIndex}`),
          cells: Array.isArray(row?.cells)
            ? row.cells.map((cell, cellIndex) => ({
                column: String(cell?.column || ""),
                value: String(cell?.value ?? ""),
                colspan: Math.max(1, Number.parseInt(cell?.colspan ?? 1, 10) || 1),
                cell_key: `${row?.row_key || rowIndex}:${cell?.column || cellIndex}`,
              }))
            : [],
        }))
      : [],
  };
}

function normalizeFooterBlock(block, index) {
  const type = String(block?.type || "readonly_grid").trim();
  if (type === "inventory_table") {
    const columns = Array.isArray(block?.columns) && block.columns.length
      ? block.columns.map((column, columnIndex) => normalizeFooterInventoryColumn(column, columnIndex))
      : DEFAULT_FOOTER_INVENTORY_COLUMNS.map((column, columnIndex) => normalizeFooterInventoryColumn(column, columnIndex));
    const rows = Array.isArray(block?.rows)
      ? block.rows.map((row) => normalizeFooterInventoryRow(row, columns))
      : [];
    return {
      id: String(block?.id || `footer_inventory_${index}`),
      type: "inventory_table",
      title: String(block?.title || "交接确认"),
      group_title: String(block?.group_title || "工具及物品交接清点"),
      columns,
      rows: rows.length ? rows : [blankFooterInventoryRow(columns)],
    };
  }
  return normalizeReadonlyFooterBlock(block, index);
}

function normalizeCapacityRoomRow(row, index) {
  const room = String(row?.room || `M${index + 1}`).trim() || `M${index + 1}`;
  const rowNumber = Number.parseInt(String(row?.row || 0), 10) || 0;
  return {
    room,
    label: String(row?.label || `${room}包间`).trim() || `${room}包间`,
    row: rowNumber,
    total_cell: String(row?.total_cell || "").trim().toUpperCase(),
    powered_cell: String(row?.powered_cell || "").trim().toUpperCase(),
    aircon_cell: String(row?.aircon_cell || "").trim().toUpperCase(),
    total_cabinets: String(row?.total_cabinets ?? ""),
    powered_cabinets: String(row?.powered_cabinets ?? ""),
    aircon_started: String(row?.aircon_started ?? ""),
  };
}

function normalizeCapacityRoomInputs(raw = {}) {
  const rows = Array.isArray(raw?.rows) ? raw.rows.map(normalizeCapacityRoomRow) : [];
  return {
    title: String(raw?.title || "M1-M6包间机柜与空调启动台数").trim() || "M1-M6包间机柜与空调启动台数",
    rows,
  };
}

function normalizeDocument(document) {
  const fixedBlocks = Array.isArray(document?.fixed_blocks)
    ? document.fixed_blocks.map(normalizeFixedBlock)
    : [];
  const sections = Array.isArray(document?.sections)
    ? document.sections.map(normalizeSection)
    : [];
  const footerBlocks = Array.isArray(document?.footer_blocks)
    ? document.footer_blocks.map((block, index) => normalizeFooterBlock(block, index))
    : [];
  return {
    title: String(document?.title ?? ""),
    fixed_blocks: fixedBlocks,
    sections,
    footer_blocks: footerBlocks,
    cooling_pump_pressures: normalizeCoolingPumpPressures(document?.cooling_pump_pressures || {}),
    capacity_room_inputs: normalizeCapacityRoomInputs(document?.capacity_room_inputs || {}),
  };
}

function normalizeStation110State(raw = {}) {
  const upload = raw?.upload && typeof raw.upload === "object" ? raw.upload : {};
  const cloudSync = upload.cloud_sync && typeof upload.cloud_sync === "object" ? upload.cloud_sync : {};
  const batch = raw?.batch && typeof raw.batch === "object" ? raw.batch : {};
  const cloudBatch = raw?.cloud_batch && typeof raw.cloud_batch === "object" ? raw.cloud_batch : {};
  return {
    batch: {
      batch_key: String(batch.batch_key || "").trim(),
      duty_date: String(batch.duty_date || "").trim(),
      duty_shift: String(batch.duty_shift || "").trim().toLowerCase(),
      duty_shift_text: String(batch.duty_shift_text || "").trim(),
    },
    upload: {
      status: String(upload.status || "").trim().toLowerCase(),
      error: String(upload.error || "").trim(),
      original_filename: String(upload.original_filename || "").trim(),
      uploaded_at: String(upload.uploaded_at || "").trim(),
      source_sheet: upload.source_sheet && typeof upload.source_sheet === "object" ? upload.source_sheet : {},
      substation_sheet: upload.substation_sheet && typeof upload.substation_sheet === "object" ? upload.substation_sheet : {},
      parsed_110kv_rows: Array.isArray(upload.parsed_110kv_rows) ? upload.parsed_110kv_rows : [],
      parsed_main_transformer_rows: normalizeStation110MainTransformerRows(upload.parsed_main_transformer_rows),
      main_transformer_parse_error: String(upload.main_transformer_parse_error || "").trim(),
      cloud_sync: {
        status: String(cloudSync.status || "").trim().toLowerCase(),
        spreadsheet_url: String(cloudSync.spreadsheet_url || "").trim(),
        spreadsheet_title: String(cloudSync.spreadsheet_title || "").trim(),
        sheet_title: String(cloudSync.sheet_title || "110").trim() || "110",
        error: String(cloudSync.error || "").trim(),
        synced_row_count: Number.parseInt(String(cloudSync.synced_row_count || 0), 10) || 0,
        synced_column_count: Number.parseInt(String(cloudSync.synced_column_count || 0), 10) || 0,
        updated_at: String(cloudSync.updated_at || "").trim(),
      },
    },
    cloud_batch: {
      status: String(cloudBatch.status || "").trim().toLowerCase(),
      spreadsheet_url: String(cloudBatch.spreadsheet_url || "").trim(),
      spreadsheet_title: String(cloudBatch.spreadsheet_title || "").trim(),
      error: String(cloudBatch.error || "").trim(),
    },
  };
}

function normalizeStationHDutyFocusImageStatus(raw = {}) {
  const status = String(raw?.status || "").trim().toLowerCase();
  return {
    status: ["current", "stale", "missing"].includes(status) ? status : "missing",
    available: Boolean(raw?.available),
    current: Boolean(raw?.current),
    generated: Boolean(raw?.generated),
    generated_at: String(raw?.generated_at || "").trim(),
    content_hash: String(raw?.content_hash || "").trim(),
    image_sha256: String(raw?.image_sha256 || "").trim(),
  };
}

function normalizeStationHDutyFocus(raw = {}) {
  const rawRows = Array.isArray(raw?.rows) ? raw.rows : [];
  const rowByBuilding = new Map(rawRows.map((item) => [String(item?.building || "").trim(), item]));
  const rows = STATION_H_DUTY_FOCUS_BUILDINGS.map((building) => {
    const source = rowByBuilding.get(building) || {};
    const sourceModes = source?.modes && typeof source.modes === "object" ? source.modes : {};
    const modes = {};
    for (let unit = 1; unit <= 6; unit += 1) {
      const value = String(sourceModes[String(unit)] || "△").trim();
      modes[String(unit)] = STATION_H_DUTY_FOCUS_MODES.includes(value) ? value : "△";
    }
    return {
      building,
      modes,
      change_note: String(source?.change_note || "").trim(),
    };
  });
  const rawChecks = raw?.checks && typeof raw.checks === "object" ? raw.checks : {};
  const checks = {};
  for (let row = 11; row <= 39; row += 1) checks[String(row)] = String(rawChecks[String(row)] ?? "");
  const rawSignatures = raw?.signatures && typeof raw.signatures === "object" ? raw.signatures : {};
  const normalizeSignature = (value = {}) => ({
    selection_id: String(value?.selection_id || "").trim(),
    table_id: String(value?.table_id || "").trim(),
    record_id: String(value?.record_id || "").trim(),
    name: String(value?.name || "").trim(),
    signature_revision: String(value?.signature_revision || "").trim(),
    match_source: ["auto", "manual"].includes(String(value?.match_source || "").trim().toLowerCase())
      ? String(value.match_source).trim().toLowerCase()
      : (String(value?.selection_id || "").trim() ? "manual" : "auto"),
  });
  const rawDirectory = raw?.signature_directory && typeof raw.signature_directory === "object"
    ? raw.signature_directory
    : {};
  const signaturePeople = Array.isArray(rawDirectory.people)
    ? rawDirectory.people.map((item) => ({
      selection_id: String(item?.selection_id || "").trim(),
      table_id: String(item?.table_id || "").trim(),
      record_id: String(item?.record_id || "").trim(),
      source_label: String(item?.source_label || "").trim(),
      name: String(item?.name || "").trim(),
      employee_no: String(item?.employee_no || "").trim(),
      building: String(item?.building || "").trim(),
      role: String(item?.role || "").trim(),
      signature_revision: String(item?.signature_revision || "").trim(),
      available: Boolean(item?.available),
      availability: String(item?.availability || "").trim(),
    })).filter((item) => item.selection_id && item.name)
    : [];
  return {
    date_text: String(raw?.date_text || "").trim(),
    shift: String(raw?.shift || "").trim().toLowerCase(),
    rows,
    checks,
    check_items: Array.isArray(raw?.check_items)
      ? raw.check_items.map((item) => ({
        row: Number.parseInt(String(item?.row || 0), 10) || 0,
        cell: String(item?.cell || "").trim(),
        label: String(item?.label || "").trim(),
      })).filter((item) => item.row >= 11 && item.row <= 39)
      : [],
    mode_options: Array.isArray(raw?.mode_options) && raw.mode_options.length
      ? raw.mode_options.map((item) => String(item || "").trim()).filter(Boolean)
      : [...STATION_H_DUTY_FOCUS_MODES],
    signatures: {
      handover: normalizeSignature(rawSignatures.handover),
      takeover: normalizeSignature(rawSignatures.takeover),
    },
    signature_directory: {
      people: signaturePeople,
      refreshed_at: String(rawDirectory.refreshed_at || "").trim(),
      error: String(rawDirectory.error || "").trim(),
    },
    print_ready: Boolean(raw?.print_ready),
    print_block_reason: String(raw?.print_block_reason || "").trim(),
    image_status: normalizeStationHDutyFocusImageStatus(raw?.image_status || {}),
    source: String(raw?.source || "").trim(),
    auto_source: raw?.auto_source && typeof raw.auto_source === "object" ? raw.auto_source : {},
    error: String(raw?.error || "").trim(),
  };
}

function cloneStationHDutyFocus(value = {}) {
  return normalizeStationHDutyFocus(JSON.parse(JSON.stringify(value || {})));
}

function normalizeStationHSectionSchema(raw) {
  if (!Array.isArray(raw)) return [];
  return raw
    .map((section) => ({
      name: String(section?.name || "").trim(),
      columns: Array.isArray(section?.columns)
        ? section.columns
          .map((column) => ({ key: String(column?.key || "").trim(), label: String(column?.label || "").trim() }))
          .filter((column) => column.key)
        : [],
      rows: Array.isArray(section?.rows)
        ? section.rows.map((row) => Number(row)).filter((row) => Number.isFinite(row))
        : [],
    }))
    .filter((section) => section.name && section.columns.length);
}

// 未保存的分类沿用模板行数；保存过的分类保留实际行数。
function normalizeStationHSections(rawSections, rawSchema) {
  const schema = normalizeStationHSectionSchema(rawSchema);
  const source = rawSections && typeof rawSections === "object" ? rawSections : {};
  const result = {};
  for (const section of schema) {
    const incoming = Array.isArray(source[section.name]) ? source[section.name] : section.rows.map(() => ({}));
    const rows = [];
    for (let index = 0; index < incoming.length; index += 1) {
      const sourceRow = incoming[index] && typeof incoming[index] === "object" ? incoming[index] : {};
      const sourceCells = sourceRow.cells && typeof sourceRow.cells === "object" ? sourceRow.cells : {};
      const cells = {};
      for (const column of section.columns) {
        const value = sourceCells[column.key];
        cells[column.key] = value == null ? "" : String(value);
      }
      rows.push({ cells });
    }
    result[section.name] = rows;
  }
  return result;
}

function normalizeStationHState(raw = {}) {
  const batch = raw?.batch && typeof raw.batch === "object" ? raw.batch : {};
  const selection = raw?.selection && typeof raw.selection === "object" ? raw.selection : {};
  const options = raw?.options && typeof raw.options === "object" ? raw.options : {};
  const normalizeOption = (item) => ({
    name: String(item?.name || "").trim(),
    label: String(item?.label || item?.name || "").trim(),
    role: String(item?.role || "").trim(),
  });
  return {
    ok: raw?.ok !== false,
    building: String(raw?.building || "H楼").trim() || "H楼",
    batch: {
      duty_date: String(batch.duty_date || "").trim(),
      duty_shift: String(batch.duty_shift || "").trim().toLowerCase(),
      duty_shift_label: String(batch.duty_shift_label || shiftTextFromCode(batch.duty_shift)).trim(),
      batch_key: String(batch.batch_key || "").trim(),
    },
    saved: Boolean(raw?.saved),
    historical: Boolean(raw?.historical),
    selection: {
      current_people_text: String(selection.current_people_text || "").trim(),
      next_people_text: String(selection.next_people_text || "").trim(),
      long_day_people_text: String(selection.long_day_people_text || "").trim(),
      source: String(selection.source || "").trim(),
      resolved_source: String(selection.resolved_source || "").trim(),
      people_source: String(selection.people_source || "").trim(),
      long_day_source: String(selection.long_day_source || "").trim(),
      updated_at: String(selection.updated_at || "").trim(),
    },
    options: {
      current_people: Array.isArray(options.current_people)
        ? options.current_people.map(normalizeOption).filter((item) => item.name)
        : [],
      next_people: Array.isArray(options.next_people)
        ? options.next_people.map(normalizeOption).filter((item) => item.name)
        : [],
      long_day_people: Array.isArray(options.long_day_people)
        ? options.long_day_people.map(normalizeOption).filter((item) => item.name)
        : [],
    },
    rules: raw?.rules && typeof raw.rules === "object" ? raw.rules : {},
    candidate_source: raw?.candidate_source && typeof raw.candidate_source === "object" ? raw.candidate_source : {},
    duty_focus: normalizeStationHDutyFocus(raw?.duty_focus || {}),
    training_rows: Array.isArray(raw?.training_rows) ? cloneDeep(raw.training_rows) : [],
    training_preview_row_ids: Array.isArray(raw?.training_preview_row_ids) ? raw.training_preview_row_ids : [],
    deleted_training_row_ids: Array.isArray(raw?.deleted_training_row_ids) ? raw.deleted_training_row_ids : [],
    section_schema: normalizeStationHSectionSchema(raw?.section_schema),
    sections: normalizeStationHSections(raw?.sections, raw?.section_schema),
    sections_revision: Number(raw?.sections_revision || 0),
  };
}

function station110StatusText(status) {
  const normalized = String(status || "").trim().toLowerCase();
  if (normalized === "success") return "已上传";
  if (normalized === "parsed") return "已解析";
  if (normalized === "failed") return "解析失败";
  if (normalized === "pending") return "待同步";
  return "未上传";
}

function station110CloudStatusText(status) {
  const normalized = String(status || "").trim().toLowerCase();
  if (normalized === "success") return "班次附件多维记录已同步";
  if (normalized === "failed") return "班次附件多维记录同步失败";
  if (normalized === "pending") return "班次附件多维记录待同步";
  if (normalized === "skipped") return "班次附件多维记录已跳过";
  return "班次附件多维记录未同步";
}

function emptyDirtyRegions() {
  return {
    fixed_blocks: false,
    sections: false,
    footer_inventory: false,
    cooling_pump_pressures: false,
    capacity_room_inputs: false,
  };
}

function cloneDirtyRegions(dirtyRegions) {
  return {
    fixed_blocks: Boolean(dirtyRegions?.fixed_blocks),
    sections: Boolean(dirtyRegions?.sections),
    footer_inventory: Boolean(dirtyRegions?.footer_inventory),
    cooling_pump_pressures: Boolean(dirtyRegions?.cooling_pump_pressures),
    capacity_room_inputs: Boolean(dirtyRegions?.capacity_room_inputs),
  };
}

function normalizeCapacityTrackedCells(rawTrackedCells) {
  const seen = new Set();
  return [
    ...(Array.isArray(rawTrackedCells) ? rawTrackedCells : []),
    ...CAPACITY_SYNC_TRACKED_CELLS,
  ]
    .map((item) => String(item || "").trim().toUpperCase())
    .filter(Boolean)
    .filter((cell) => {
      if (seen.has(cell)) return false;
      seen.add(cell);
      return true;
    });
}

function normalizeCapacitySync(raw) {
  const status = String(raw?.status || "").trim().toLowerCase();
  const normalizedStatus = ["ready", "pending", "pending_input", "missing_file", "failed"].includes(status)
    ? status
    : "failed";
  return {
    status: normalizedStatus,
    updated_at: String(raw?.updated_at || "").trim(),
    error: String(raw?.error || "").trim(),
    tracked_cells: normalizeCapacityTrackedCells(raw?.tracked_cells),
    input_signature: String(raw?.input_signature || "").trim(),
  };
}

function hasInventoryFooterBlock(document) {
  const footerBlocks = Array.isArray(document?.footer_blocks) ? document.footer_blocks : [];
  return footerBlocks.some((block) => String(block?.type || "").trim() === "inventory_table");
}

function mergeInventoryFooterBlock(currentDocument, nextDocument) {
  if (!hasInventoryFooterBlock(currentDocument) || hasInventoryFooterBlock(nextDocument)) {
    return nextDocument;
  }
  const currentFooterBlocks = Array.isArray(currentDocument?.footer_blocks) ? currentDocument.footer_blocks : [];
  const nextFooterBlocks = Array.isArray(nextDocument?.footer_blocks) ? nextDocument.footer_blocks : [];
  const inventoryBlock = currentFooterBlocks.find((block) => String(block?.type || "").trim() === "inventory_table");
  if (!inventoryBlock) {
    return nextDocument;
  }
  return {
    ...nextDocument,
    footer_blocks: [cloneDeep(inventoryBlock), ...nextFooterBlocks],
  };
}

function normalizeReviewPathname(pathname = window.location.pathname) {
  const raw = String(pathname || "").trim();
  try {
    return decodeURIComponent(raw);
  } catch (_err) {
    return raw;
  }
}

export function isHandoverReviewPath(pathname = window.location.pathname) {
  return REVIEW_PATH_RE.test(normalizeReviewPathname(pathname));
}

function resolveReviewBuildingCode(pathname = window.location.pathname) {
  const match = normalizeReviewPathname(pathname).match(REVIEW_PATH_RE);
  const code = match ? String(match[1] || "").toLowerCase() : "";
  if (code === "110站") return "110";
  if (code === "h楼") return "h";
  if (/^[a-e]楼$/i.test(code)) return code.slice(0, 1).toLowerCase();
  return code;
}

function resolveReviewSelection(search = window.location.search) {
  const params = new URLSearchParams(String(search || ""));
  const sessionId = String(params.get("session_id") || "").trim();
  const dutyDate = String(params.get("duty_date") || "").trim();
  const dutyShift = String(params.get("duty_shift") || "").trim().toLowerCase();
  if (sessionId) {
    return { sessionId, dutyDate: "", dutyShift: "" };
  }
  if (dutyDate && ["day", "night"].includes(dutyShift)) {
    return { sessionId: "", dutyDate, dutyShift };
  }
  return { sessionId: "", dutyDate: "", dutyShift: "" };
}

function normalizeReviewContext(raw = {}, fallback = {}) {
  const fallbackDutyDate = String(fallback?.dutyDate || fallback?.duty_date || "").trim();
  const fallbackDutyShift = String(fallback?.dutyShift || fallback?.duty_shift || "").trim().toLowerCase();
  const dutyDate = String(raw?.duty_date || fallbackDutyDate || "").trim();
  const dutyShift = String(raw?.duty_shift || fallbackDutyShift || "").trim().toLowerCase();
  const normalizedShift = ["day", "night"].includes(dutyShift) ? dutyShift : "";
  const readyValue = typeof raw?.ready === "boolean" ? raw.ready : Boolean(raw?.status === "ready");
  return {
    status: String(raw?.status || (readyValue ? "ready" : "")).trim(),
    ready: readyValue,
    duty_date: dutyDate,
    duty_shift: normalizedShift,
    duty_shift_text: String(raw?.duty_shift_text || shiftTextFromCode(normalizedShift)).trim(),
    batch_key: String(raw?.batch_key || "").trim(),
    message: String(raw?.message || "").trim(),
  };
}

function normalizeHistoryPayload(raw, fallbackSession = null) {
  const sessionItems = Array.isArray(raw?.sessions)
    ? raw.sessions
        .filter((item) => item && typeof item === "object" && String(item.session_id || "").trim())
        .map((item) => ({
          session_id: String(item.session_id || "").trim(),
          building: String(item.building || "").trim(),
          duty_date: String(item.duty_date || "").trim(),
          duty_shift: String(item.duty_shift || "").trim().toLowerCase(),
          revision: Number(item.revision || 0),
          confirmed: Boolean(item.confirmed),
          updated_at: String(item.updated_at || "").trim(),
          output_file: String(item.output_file || "").trim(),
          has_output_file: Boolean(item.has_output_file),
          capacity_output_file: String(item.capacity_output_file || "").trim(),
          has_capacity_output_file: Boolean(item.has_capacity_output_file),
          is_latest: Boolean(item.is_latest),
          label: String(item.label || "").trim(),
        }))
    : [];
  const fallbackSessionId = String(fallbackSession?.session_id || "").trim();
  const latestSessionId = String(raw?.latest_session_id || "").trim();
  const selectedSessionId = String(raw?.selected_session_id || fallbackSessionId).trim();
  const selectedIsLatest =
    typeof raw?.selected_is_latest === "boolean"
      ? raw.selected_is_latest
      : Boolean(selectedSessionId && latestSessionId && selectedSessionId === latestSessionId);
  const selectedInHistoryList =
    typeof raw?.selected_in_history_list === "boolean"
      ? raw.selected_in_history_list
      : sessionItems.some((item) => item.session_id === selectedSessionId);
  const selectedHistoryExcludedReason = String(raw?.selected_history_excluded_reason || "").trim();
  const historyLimit = Math.max(0, Number.parseInt(raw?.history_limit ?? 10, 10) || 10);
  const historyRule = String(raw?.history_rule || "").trim() || "generated_files";
  return {
    latest_session_id: latestSessionId,
    selected_session_id: selectedSessionId,
    selected_is_latest: selectedIsLatest,
    selected_in_history_list: selectedInHistoryList,
    selected_history_excluded_reason: selectedHistoryExcludedReason,
    history_limit: historyLimit,
    history_rule: historyRule,
    sessions: sessionItems,
  };
}

function emptyConcurrencyState(revision = 0) {
  return {
    current_revision: Number.parseInt(String(revision || 0), 10) || 0,
    active_editor: null,
    lease_expires_at: "",
    is_editing_elsewhere: false,
    client_holds_lock: false,
  };
}

function normalizeConcurrencyPayload(raw, fallbackRevision = 0) {
  const activeEditor = raw?.active_editor && typeof raw.active_editor === "object"
    ? {
        holder_label: String(raw.active_editor.holder_label || "").trim(),
        claimed_at: String(raw.active_editor.claimed_at || "").trim(),
        last_heartbeat_at: String(raw.active_editor.last_heartbeat_at || "").trim(),
      }
    : null;
  return {
    current_revision: Number.parseInt(String(raw?.current_revision ?? fallbackRevision ?? 0), 10) || 0,
    active_editor: activeEditor && activeEditor.holder_label ? activeEditor : null,
    lease_expires_at: String(raw?.lease_expires_at || "").trim(),
    is_editing_elsewhere: Boolean(raw?.is_editing_elsewhere),
    client_holds_lock: Boolean(raw?.client_holds_lock),
  };
}

function normalizeSharedLockPayload(raw, fallbackRevision = 0) {
  const base = normalizeConcurrencyPayload(raw, fallbackRevision);
  if (base.active_editor && raw?.active_editor?.holder_building) {
    base.active_editor.holder_building = String(raw.active_editor.holder_building || "").trim();
  }
  base.dirty = Boolean(raw?.dirty);
  base.dirty_at = String(raw?.dirty_at || "").trim();
  base.dirty_by_building = String(raw?.dirty_by_building || "").trim();
  base.dirty_by_client = String(raw?.dirty_by_client || "").trim();
  return base;
}

function normalizeDisplayBadge(raw, fallback = {}) {
  return {
    code: String(raw?.code || fallback.code || "").trim(),
    text: String(raw?.text || fallback.text || "").trim(),
    tone: String(raw?.tone || fallback.tone || "neutral").trim() || "neutral",
    emphasis: String(raw?.emphasis || fallback.emphasis || "soft").trim() || "soft",
    icon: String(raw?.icon || fallback.icon || "dot").trim() || "dot",
  };
}

function normalizeDisplayAction(raw, fallback = {}) {
  return {
    allowed: Boolean(raw?.allowed ?? fallback.allowed),
    visible: Boolean(raw?.visible ?? fallback.visible ?? true),
    pending: Boolean(raw?.pending ?? fallback.pending),
    label: String(raw?.label || fallback.label || "").trim(),
    disabledReason: String(raw?.disabled_reason || fallback.disabledReason || "").trim(),
    reasonCode: String(raw?.reason_code || fallback.reasonCode || "").trim(),
    tone: String(raw?.tone || fallback.tone || "neutral").trim() || "neutral",
    variant: String(raw?.variant || fallback.variant || "secondary").trim() || "secondary",
  };
}

function normalizeDisplayItem(raw, fallback = {}) {
  return {
    status: String(raw?.status || fallback.status || "unknown").trim().toLowerCase() || "unknown",
    text: String(raw?.text || fallback.text || "").trim(),
    tone: String(raw?.tone || fallback.tone || "neutral").trim() || "neutral",
    reason_code: String(raw?.reason_code || fallback.reason_code || "").trim(),
    detail_text: String(raw?.detail_text || fallback.detail_text || "").trim(),
  };
}

function normalizeReviewDisplayState(raw = {}) {
  const actions = raw?.actions && typeof raw.actions === "object" ? raw.actions : {};
  const headerBadges = Array.isArray(raw?.header_badges)
    ? raw.header_badges
        .filter((item) => item && typeof item === "object")
        .map((item) => normalizeDisplayBadge(item))
        .filter((item) => item.text)
    : [];
  const statusBanners = Array.isArray(raw?.status_banners)
    ? raw.status_banners
        .filter((item) => item && typeof item === "object")
        .map((item) => ({
          code: String(item.code || "").trim(),
          text: String(item.text || "").trim(),
          tone: String(item.tone || "neutral").trim() || "neutral",
        }))
        .filter((item) => item.text)
    : [];
  const trackedCells = normalizeCapacityTrackedCells(raw?.capacity_sync?.tracked_cells);
  return {
    mode: normalizeDisplayBadge(raw?.mode, {
      code: "unknown",
      text: "",
      tone: "neutral",
      emphasis: "soft",
      icon: "dot",
    }),
    header_badges: headerBadges,
    confirm_badge: normalizeDisplayBadge(raw?.confirm_badge, {
      code: "unknown",
      text: "",
      tone: "neutral",
      emphasis: "soft",
      icon: "dot",
    }),
    lock_state: {
      status: String(raw?.lock_state?.status || "unknown").trim() || "unknown",
      text: String(raw?.lock_state?.text || "").trim(),
      tone: String(raw?.lock_state?.tone || "neutral").trim() || "neutral",
      reason_code: String(raw?.lock_state?.reason_code || "").trim(),
    },
    history_hint: String(raw?.history_hint || "").trim(),
    save_state: normalizeDisplayItem(raw?.save_state, {
      status: "unknown",
      text: "",
      tone: "neutral",
      reason_code: "",
      detail_text: "",
    }),
    download_state: normalizeDisplayItem(raw?.download_state, {
      status: "unknown",
      text: "",
      tone: "neutral",
      reason_code: "",
      detail_text: "",
    }),
    capacity_download_state: normalizeDisplayItem(raw?.capacity_download_state, {
      status: "unknown",
      text: "",
      tone: "neutral",
      reason_code: "",
      detail_text: "",
    }),
    confirm_state: normalizeDisplayItem(raw?.confirm_state, {
      status: "unknown",
      text: "",
      tone: "neutral",
      reason_code: "",
      detail_text: "",
    }),
    cloud_sheet: {
      status: String(raw?.cloud_sheet?.status || "").trim().toLowerCase(),
      text: String(raw?.cloud_sheet?.text || "").trim(),
      tone: String(raw?.cloud_sheet?.tone || "neutral").trim() || "neutral",
      reason_code: String(raw?.cloud_sheet?.reason_code || "").trim(),
      url: String(raw?.cloud_sheet?.url || "").trim(),
      error: String(raw?.cloud_sheet?.error || "").trim(),
    },
    excel_sync: {
      status: String(raw?.excel_sync?.status || "unknown").trim().toLowerCase(),
      text: String(raw?.excel_sync?.text || "").trim(),
      tone: String(raw?.excel_sync?.tone || "neutral").trim() || "neutral",
      reason_code: String(raw?.excel_sync?.reason_code || "").trim(),
      error: String(raw?.excel_sync?.error || "").trim(),
      synced_revision: Number.parseInt(String(raw?.excel_sync?.synced_revision || 0), 10) || 0,
      pending_revision: Number.parseInt(String(raw?.excel_sync?.pending_revision || 0), 10) || 0,
    },
    capacity_sync: {
      status: String(raw?.capacity_sync?.status || "unknown").trim().toLowerCase(),
      text: String(raw?.capacity_sync?.text || "").trim(),
      tone: String(raw?.capacity_sync?.tone || "neutral").trim() || "neutral",
      reason_code: String(raw?.capacity_sync?.reason_code || "").trim(),
      error: String(raw?.capacity_sync?.error || "").trim(),
      tracked_cells: trackedCells,
      updated_at: String(raw?.capacity_sync?.updated_at || "").trim(),
    },
    document_state: {
      status: String(raw?.document_state?.status || "unknown").trim().toLowerCase(),
      text: String(raw?.document_state?.text || "").trim(),
      tone: String(raw?.document_state?.tone || "neutral").trim() || "neutral",
      reason_code: String(raw?.document_state?.reason_code || "").trim(),
      detail_text: String(raw?.document_state?.detail_text || "").trim(),
      should_reload_document: Boolean(raw?.document_state?.should_reload_document),
    },
    defaults_sync: normalizeDisplayItem(raw?.defaults_sync, {
      status: "unknown",
      text: "",
      tone: "neutral",
      reason_code: "",
      detail_text: "",
    }),
    status_banners: statusBanners,
    actions: {
      refresh: normalizeDisplayAction(actions.refresh, { allowed: false, visible: false, label: "刷新", tone: "neutral", variant: "secondary" }),
      save: normalizeDisplayAction(actions.save, { allowed: false, visible: false, label: "保存", tone: "primary", variant: "primary" }),
      download: normalizeDisplayAction(actions.download, { allowed: false, visible: false, label: "下载交接班日志", tone: "neutral", variant: "secondary" }),
      capacity_download: normalizeDisplayAction(actions.capacity_download, { allowed: false, visible: false, label: "下载交接班容量报表", tone: "neutral", variant: "secondary" }),
      capacity_image_send: normalizeDisplayAction(actions.capacity_image_send, { allowed: false, visible: false, label: "发送审核文本和容量表图片", tone: "neutral", variant: "secondary" }),
      regenerate: normalizeDisplayAction(actions.regenerate, { allowed: false, visible: false, label: "重新生成交接班及容量表", tone: "warning", variant: "warning" }),
      confirm: normalizeDisplayAction(actions.confirm, { allowed: false, visible: false, label: "生成成品并提交", tone: "warning", variant: "warning" }),
      retry_cloud_sync: normalizeDisplayAction(actions.retry_cloud_sync, { allowed: false, visible: false, label: "重试班次附件多维记录", tone: "warning", variant: "warning" }),
      update_history_cloud_sync: normalizeDisplayAction(actions.update_history_cloud_sync, { allowed: false, visible: false, label: "更新班次附件多维记录", tone: "warning", variant: "warning" }),
      return_to_latest: normalizeDisplayAction(actions.return_to_latest, { allowed: false, visible: false, label: "返回最新", tone: "neutral", variant: "secondary" }),
    },
  };
}

function resolveReviewActionDisabledReasonStrict(baseAction, pendingText = "请求处理中，请稍候") {
  const action = baseAction && typeof baseAction === "object" ? baseAction : {};
  if (action.allowed === false) {
    return String(action.disabledReason || "").trim();
  }
  if (action.pending) {
    return String(pendingText || "").trim() || "请求处理中，请稍候";
  }
  return "";
}

function resolveOperationFeedbackText(payload, fallback = "") {
  const feedback = payload?.operation_feedback;
  if (feedback && typeof feedback === "object") {
    const text = String(feedback.text || feedback.detail_text || "").trim();
    if (text) {
      return text;
    }
  }
  return String(fallback || "").trim();
}

function badgeVmFromDisplayItem(item, fallback = {}) {
  const normalized = item && typeof item === "object" ? item : {};
  const text = String(normalized.text || fallback.text || "").trim();
  if (!text) {
    return null;
  }
  return badgeVm(
    text,
    String(normalized.tone || fallback.tone || "neutral").trim() || "neutral",
    String(fallback.emphasis || "soft").trim() || "soft",
    String(fallback.icon || "dot").trim() || "dot",
  );
}

function buildReviewActionVmBase({
  baseAction,
  fallbackLabel = "",
  inFlight = false,
  inFlightText = "",
  disabled = false,
}) {
  const action = baseAction && typeof baseAction === "object" ? baseAction : {};
  return {
    text: (inFlight || action.pending)
      ? (String(inFlightText || "").trim() || String(action.label || "").trim() || fallbackLabel)
      : (String(action.label || "").trim() || fallbackLabel),
    disabled: Boolean(disabled),
    disabledReason: resolveReviewActionDisabledReasonStrict(action),
  };
}

function emptyReviewCloudSheetVm() {
  return {
    status: "unknown",
    text: "",
    tone: "neutral",
    reason_code: "",
    url: "",
    error: "",
  };
}

function mountHandover110StationApp(Vue) {
  const { createApp, ref, computed, onMounted, onBeforeUnmount } = Vue;
  createApp({
    setup() {
      const initialSelection = resolveReviewSelection();
      const hasExplicitDutySelection = Boolean(initialSelection.dutyDate && initialSelection.dutyShift);
      const loading = ref(true);
      const parsing = ref(false);
      const uploading = ref(false);
      const retrying = ref(false);
      const savingParsedRows = ref(false);
      const errorText = ref("");
      const statusText = ref("");
      const dutyDate = ref(String(initialSelection.dutyDate || "").trim());
      const dutyShift = ref(["day", "night"].includes(String(initialSelection.dutyShift || "").trim().toLowerCase())
        ? String(initialSelection.dutyShift || "").trim().toLowerCase()
        : "");
      const station110ManualDutySelection = ref(hasExplicitDutySelection);
      const selectedFile = ref(null);
      const state = ref(normalizeStation110State({}));
      const editableParsedRows = ref([]);
      const parsedRowsDirty = ref(false);
      const editableMainTransformerRows = ref([]);
      const mainTransformerRowsDirty = ref(false);
      let station110RefreshTimer = null;
      let station110RequestSeq = 0;

      const batchText = computed(() => {
        const date = dutyDate.value || state.value.batch.duty_date || "-";
        const shiftValue = dutyShift.value || state.value.batch.duty_shift || "";
        const shift = shiftValue === "night" ? "夜班" : shiftValue === "day" ? "白班" : "自动判断";
        return `${date} ${shift}`;
      });
      const upload = computed(() => state.value.upload || normalizeStation110State({}).upload);
      const cloudUrl = computed(() => upload.value.cloud_sync.spreadsheet_url || state.value.cloud_batch.spreadsheet_url || "");
      const uploadStatusText = computed(() => station110StatusText(upload.value.status));
      const cloudStatusText = computed(() => station110CloudStatusText(upload.value.cloud_sync.status));
      const cloudTone = computed(() => {
        const status = upload.value.cloud_sync.status;
        if (status === "success") return "success";
        if (status === "failed") return "danger";
        if (status === "pending") return "warning";
        return "neutral";
      });
      const canRetryCloudSync = computed(() => Boolean(upload.value.status === "success" && !loading.value && !parsing.value && !uploading.value && !retrying.value));
      const parsedRows = computed(() => editableParsedRows.value);
      const mainTransformerRows = computed(() => editableMainTransformerRows.value);
      const canSaveParsedRows = computed(() => Boolean(
        (parsedRowsDirty.value || mainTransformerRowsDirty.value)
        && parsedRows.value.length
        && mainTransformerRows.value.length
        && !loading.value
        && !parsing.value
        && !uploading.value
        && !retrying.value
        && !savingParsedRows.value,
      ));
      const sourceSheetText = computed(() => {
        const sheet = upload.value.source_sheet || {};
        const rowCount = Number.parseInt(String(sheet.recognized_row_count ?? sheet.data_row_count ?? sheet.max_row ?? 0), 10) || 0;
        if (!sheet.title && rowCount <= 0) return "-";
        return `${rowCount}行已识别`;
      });
      const substationSheetText = computed(() => {
        const sheet = upload.value.substation_sheet || {};
        const sheetIndex = Number.parseInt(String(sheet.sheet_index || 0), 10) || 0;
        const title = String(sheet.title || "").trim();
        const rowCount = Number.parseInt(String(sheet.parsed_row_count || 0), 10) || 0;
        if (!title && rowCount <= 0) return "-";
        const prefix = sheetIndex > 0 ? `第${sheetIndex}个sheet` : "目标sheet";
        return `${prefix}${title ? `：${title}` : ""} (${rowCount}行已识别)`;
      });

      function applyState(raw, { forceParsedRows = false } = {}) {
        const normalized = normalizeStation110State(raw || {});
        state.value = normalized;
        if (normalized.batch.duty_date) dutyDate.value = normalized.batch.duty_date;
        if (["day", "night"].includes(normalized.batch.duty_shift)) dutyShift.value = normalized.batch.duty_shift;
        if (forceParsedRows || !parsedRowsDirty.value) {
          editableParsedRows.value = normalizeStation110ParsedRows(normalized.upload.parsed_110kv_rows);
          parsedRowsDirty.value = false;
        }
        if (forceParsedRows || !mainTransformerRowsDirty.value) {
          editableMainTransformerRows.value = normalizeStation110MainTransformerRows(normalized.upload.parsed_main_transformer_rows);
          mainTransformerRowsDirty.value = false;
        }
      }

      function buildStation110ContextPayload() {
        if (!station110ManualDutySelection.value || !dutyDate.value || !dutyShift.value) {
          return {};
        }
        return {
          duty_date: dutyDate.value,
          duty_shift: dutyShift.value,
        };
      }

      function onStation110DutyChange() {
        station110ManualDutySelection.value = true;
        editableParsedRows.value = [];
        parsedRowsDirty.value = false;
        editableMainTransformerRows.value = [];
        mainTransformerRowsDirty.value = false;
        void refreshStatus();
      }

      function buildStation110SaveContextPayload() {
        return {
          duty_date: dutyDate.value || state.value.batch.duty_date || "",
          duty_shift: dutyShift.value || state.value.batch.duty_shift || "",
        };
      }

      function updateParsedRowCell(rowIndex, key, value) {
        if (!SUBSTATION_110KV_VALUE_KEYS.includes(key)) return;
        const index = Number.parseInt(String(rowIndex), 10);
        if (Number.isNaN(index) || index < 0 || index >= editableParsedRows.value.length) return;
        const nextRows = editableParsedRows.value.map((row, currentIndex) => {
          if (currentIndex !== index) return row;
          return { ...row, [key]: String(value ?? "") };
        });
        editableParsedRows.value = nextRows;
        parsedRowsDirty.value = true;
      }

      function updateMainTransformerCell(rowIndex, key, value) {
        if (!STATION_110_MAIN_TRANSFORMER_VALUE_KEYS.includes(key)) return;
        const index = Number.parseInt(String(rowIndex), 10);
        if (Number.isNaN(index) || index < 0 || index >= editableMainTransformerRows.value.length) return;
        const nextRows = editableMainTransformerRows.value.map((row, currentIndex) => {
          if (currentIndex !== index) return row;
          return { ...row, [key]: String(value ?? ""), missing_fields: [] };
        });
        editableMainTransformerRows.value = nextRows;
        mainTransformerRowsDirty.value = true;
      }

      async function saveParsedRows() {
        if (!canSaveParsedRows.value) return;
        savingParsedRows.value = true;
        errorText.value = "";
        statusText.value = "正在保存110KV识别结果...";
        try {
          const response = await saveHandoverReview110StationParsedRowsApi({
            ...buildStation110SaveContextPayload(),
            rows: normalizeStation110ParsedRows(editableParsedRows.value),
            main_transformer_rows: normalizeStation110MainTransformerRows(editableMainTransformerRows.value),
          });
          applyState(response, { forceParsedRows: true });
          statusText.value = "110KV识别结果已保存，各楼审核页刷新后可查看。";
        } catch (error) {
          errorText.value = String(error?.message || error || "110KV识别结果保存失败");
          statusText.value = "";
        } finally {
          savingParsedRows.value = false;
        }
      }

      function appendStation110Context(form) {
        const context = buildStation110ContextPayload();
        form.append("duty_date", context.duty_date || "");
        form.append("duty_shift", context.duty_shift || "");
      }

      async function refreshStatus({ background = false } = {}) {
        if (background && (loading.value || parsing.value || uploading.value || retrying.value || savingParsedRows.value || parsedRowsDirty.value || mainTransformerRowsDirty.value)) return;
        const requestSeq = ++station110RequestSeq;
        if (!background) {
          loading.value = true;
          errorText.value = "";
        }
        try {
          const response = await getHandoverReview110StationStatusApi({
            ...buildStation110ContextPayload(),
            _t: Date.now(),
          });
          if (requestSeq !== station110RequestSeq) return;
          if (background && (parsing.value || uploading.value || retrying.value || savingParsedRows.value || parsedRowsDirty.value || mainTransformerRowsDirty.value)) return;
          applyState(response);
          if (!background) {
            statusText.value = "110站状态已刷新";
          }
        } catch (error) {
          if (!background && requestSeq === station110RequestSeq) {
            errorText.value = String(error?.message || error || "读取110站状态失败");
          }
        } finally {
          if (!background && requestSeq === station110RequestSeq) {
            loading.value = false;
          }
        }
      }

      function onFileChange(event) {
        selectedFile.value = event?.target?.files?.[0] || null;
      }

      async function uploadFile() {
        if (!selectedFile.value) return;
        uploading.value = true;
        errorText.value = "";
        statusText.value = "正在上传110站文件...";
        try {
          if (!hasExplicitDutySelection) {
            await refreshStatus({ background: true });
          }
          const form = new FormData();
          appendStation110Context(form);
          form.append("file", selectedFile.value);
          const response = await uploadHandoverReview110StationFileApi(form);
          applyState(response, { forceParsedRows: true });
          if (response?.ok === false) {
            errorText.value = String(response?.error || response?.upload?.error || "110站文件解析失败");
            statusText.value = "";
          } else {
            const cloudStatus = String(response?.upload?.cloud_sync?.status || "").trim().toLowerCase();
            if (cloudStatus === "success") {
              statusText.value = "110站文件已上传，审核页数据和班次附件多维记录均已同步。";
            } else if (cloudStatus === "failed") {
              statusText.value = "110站文件已上传，审核页数据已回填，班次附件多维记录同步失败，可重试。";
              errorText.value = String(response?.upload?.cloud_sync?.error || "110站班次附件多维记录同步失败");
            } else {
              statusText.value = "110站文件已上传，审核页数据已回填，班次附件多维记录待同步。";
            }
          }
        } catch (error) {
          errorText.value = String(error?.message || error || "110站文件上传失败");
          statusText.value = "";
        } finally {
          uploading.value = false;
        }
      }

      async function parseFile() {
        if (!selectedFile.value) return;
        parsing.value = true;
        errorText.value = "";
        statusText.value = "正在解析110站文件...";
        try {
          if (!hasExplicitDutySelection) {
            await refreshStatus({ background: true });
          }
          const form = new FormData();
          appendStation110Context(form);
          form.append("file", selectedFile.value);
          const response = await parseHandoverReview110StationFileApi(form);
          applyState(response, { forceParsedRows: true });
          if (response?.ok === false) {
            errorText.value = String(response?.error || response?.upload?.error || "110站文件解析失败");
            statusText.value = "";
          } else {
            const sourceRows = Number.parseInt(
              String(response?.upload?.source_sheet?.recognized_row_count ?? response?.upload?.source_sheet?.max_row ?? 0),
              10,
            ) || 0;
            const kvRows = Number.parseInt(String(response?.upload?.substation_sheet?.parsed_row_count ?? 0), 10) || 0;
            const sheetIndex = Number.parseInt(String(response?.upload?.substation_sheet?.sheet_index ?? 0), 10) || 0;
            const sheetText = sheetIndex > 0 ? `第${sheetIndex}个sheet` : "110KV数据sheet";
            statusText.value = `解析完成：第1个sheet识别${sourceRows}行，${sheetText}识别${kvRows}行。`;
          }
        } catch (error) {
          errorText.value = String(error?.message || error || "110站文件解析失败");
          statusText.value = "";
        } finally {
          parsing.value = false;
        }
      }

      async function retryCloudSync() {
        retrying.value = true;
        errorText.value = "";
        statusText.value = "正在重试110站班次附件多维记录同步...";
        try {
          const response = await retryHandoverReview110StationCloudSyncApi({
            ...buildStation110ContextPayload(),
          });
          applyState(response, { forceParsedRows: true });
          if (response?.ok === false) {
            errorText.value = String(response?.error || response?.upload?.cloud_sync?.error || "110站班次附件多维记录同步失败");
            statusText.value = "";
          } else {
            statusText.value = "110站班次附件多维记录同步完成。";
          }
        } catch (error) {
          errorText.value = String(error?.message || error || "110站班次附件多维记录同步失败");
          statusText.value = "";
        } finally {
          retrying.value = false;
        }
      }

      onMounted(() => {
        void refreshStatus();
        if (!hasExplicitDutySelection) {
          station110RefreshTimer = window.setInterval(() => {
            if (!loading.value && !parsing.value && !uploading.value && !retrying.value && !savingParsedRows.value) {
              void refreshStatus({ background: true });
            }
          }, 60 * 1000);
        }
      });

      onBeforeUnmount(() => {
        station110RequestSeq += 1;
        if (station110RefreshTimer) {
          window.clearInterval(station110RefreshTimer);
          station110RefreshTimer = null;
        }
      });

      return {
        loading,
        parsing,
        uploading,
        retrying,
        savingParsedRows,
        errorText,
        statusText,
        dutyDate,
        dutyShift,
        selectedFile,
        upload,
        batchText,
        cloudUrl,
        uploadStatusText,
        cloudStatusText,
        cloudTone,
        canRetryCloudSync,
        canSaveParsedRows,
        parsedRows,
        parsedRowsDirty,
        mainTransformerRows,
        mainTransformerRowsDirty,
        sourceSheetText,
        substationSheetText,
        refreshStatus,
        onStation110DutyChange,
        updateParsedRowCell,
        updateMainTransformerCell,
        saveParsedRows,
        onFileChange,
        parseFile,
        uploadFile,
        retryCloudSync,
      };
    },
    template: HANDOVER_REVIEW_110_STATION_TEMPLATE,
  }).mount("#app");
}

function mountHandoverStationHApp(Vue) {
  const { createApp, ref, computed, onMounted, onBeforeUnmount } = Vue;
  createApp({
    setup() {
      const initialSelection = resolveReviewSelection();
      let routeHadExplicitDuty = Boolean(initialSelection.dutyDate && initialSelection.dutyShift);
      const loading = ref(true);
      const saving = ref(false);
      const attachmentUploading = ref(false);
      const attachmentRecordUrl = ref("");
      const signatureRefreshing = ref(false);
      const trainingRefreshing = ref(false);
      let stationHRequestSeq = 0;
      const signatureSearch = ref({ handover: "", takeover: "" });
      const signaturePickerOpen = ref({ handover: false, takeover: false });
      const signaturePickerActive = ref({ handover: 0, takeover: 0 });
      const printing = ref(false);
      const dutyFocusImageLoading = ref(false);
      const dutyFocusImageUrl = ref("");
      const dutyFocusImageError = ref("");
      const signaturePreviewUrls = ref({ handover: "", takeover: "" });
      const signaturePreviewLoading = ref({ handover: false, takeover: false });
      const signaturePreviewErrors = ref({ handover: "", takeover: "" });
      const errorText = ref("");
      const statusText = ref("");
      const dutyDate = ref(String(initialSelection.dutyDate || "").trim());
      const dutyShift = ref(["day", "night"].includes(String(initialSelection.dutyShift || "").trim().toLowerCase())
        ? String(initialSelection.dutyShift || "").trim().toLowerCase()
        : "");
      const state = ref(normalizeStationHState({}));
      const operatingValues = ref({});
      const operatingBaseline = ref({});
      const operatingInvalid = ref({});
      const operatingSaving = ref(false);
      const operatingLoadError = ref("");
      const operatingSaveError = ref("");
      let operatingRequest = null;
      const operatingChanges = computed(() => Object.fromEntries(STATION_H_OPERATING_FIELDS
        .filter(({ cell }) => (operatingValues.value[cell] || "") !== (operatingBaseline.value[cell] || ""))
        .map(({ cell }) => [cell, operatingValues.value[cell] || null])));
      const operatingDirty = computed(() => Object.keys(operatingChanges.value).length > 0
        || Object.keys(operatingInvalid.value).length > 0);

      function operatingResponseValues(response) {
        return Object.fromEntries(STATION_H_OPERATING_FIELDS.map(({ cell }) => [
          cell, stationHReadingText(response?.values?.[cell]),
        ]));
      }

      function setOperatingReading(cell, event) {
        operatingValues.value[cell] = event.target.value;
        let invalid = event.target.validity?.valid === false;
        const field = STATION_H_OPERATING_FIELDS.find((item) => item.cell === cell);
        const text = stationHReadingText(event.target.value);
        if (field?.allowSlash && text && text !== "/") {
          const value = Number(text);
          invalid = invalid || !STATION_H_DECIMAL_RE.test(text) || !Number.isFinite(value)
            || (field.min != null && value < field.min) || (field.max != null && value > field.max);
        }
        if (invalid) operatingInvalid.value[cell] = true;
        else delete operatingInvalid.value[cell];
        operatingSaveError.value = "";
      }

      async function saveOperatingReadings() {
        if (operatingRequest) return operatingRequest;
        if (!operatingDirty.value) return true;
        const { duty_date, duty_shift } = state.value.batch;
        if (!duty_date || !duty_shift || operatingLoadError.value) return false;
        operatingSaving.value = true;
        operatingRequest = (async () => {
          try {
            while (operatingDirty.value) {
              if (Object.keys(operatingInvalid.value).length) throw new Error("请检查运行数据的数字和取值范围");
              const draft = { ...operatingValues.value };
              const response = await saveStationHOperatingReadingsApi({
                duty_date, duty_shift, changes: { ...operatingChanges.value },
              });
              const saved = operatingResponseValues(response);
              operatingBaseline.value = saved;
              for (const { cell } of STATION_H_OPERATING_FIELDS) {
                if (operatingValues.value[cell] === draft[cell] && !operatingInvalid.value[cell]) {
                  operatingValues.value[cell] = saved[cell];
                }
              }
            }
            operatingSaveError.value = "";
            return true;
          } catch (error) {
            operatingSaveError.value = String(error?.message || "H楼运行数据自动保存失败");
            return false;
          }
        })();
        try {
          return await operatingRequest;
        } finally {
          operatingRequest = null;
          operatingSaving.value = false;
        }
      }

      const canUploadAttachment = computed(() => Boolean(state.value.batch.batch_key)
        && !loading.value && !saving.value && !signatureRefreshing.value && !trainingRefreshing.value
        && !printing.value && !dutyFocusImageLoading.value && !attachmentUploading.value && !operatingLoadError.value);
      const form = ref({
        current_people_text: "",
        next_people_text: "",
        long_day_people_text: "",
        duty_focus: normalizeStationHDutyFocus({}),
        training_rows: [],
        sections: {},
      });
      const stationHRefreshTimers = new Set();
      let stationHCandidateRetryCount = 0;
      let stationHCandidateRefreshTimer = null;
      let stationHCandidateBatchKey = "";
      let dutyFocusImageAttemptedBatchKey = "";
      let dutyFocusPrintFrame = null;
      let dutyFocusPrintCleanupTimer = null;
      const signaturePreviewKeys = { handover: "", takeover: "" };
      const selectedSectionPeople = ref({});
      const sectionEngineers = ref([]);
      const sectionPeopleLoading = ref(false);
      const sectionPeopleError = ref("");
      let sectionPeopleLoaded = false;
      const sectionEditingDisabled = computed(() => saving.value || trainingRefreshing.value || attachmentUploading.value);
      const defaultAttentionExecutor = computed(() => splitPersonNames(form.value.next_people_text)[0] || "");
      const hasAttentionDescription = (row) => !["", "/"].includes(String(row.cells.B || "").trim());
      const sectionPeople = computed(() => splitPersonNames([
        form.value.current_people_text, form.value.next_people_text, form.value.long_day_people_text,
        ...Object.values(state.value.options).flat().map((item) => item.name), ...sectionEngineers.value,
      ].join("、")));

      async function loadSectionPeople() {
        if (sectionPeopleLoaded || sectionPeopleLoading.value) return;
        sectionPeopleLoading.value = true;
        sectionPeopleError.value = "";
        try {
          const response = await getHandoverEngineerDirectoryApi();
          const rows = Array.isArray(response?.rows) ? response.rows : [];
          const sameBuilding = rows.filter((row) => String(row?.building || "").trim() === "H楼");
          sectionEngineers.value = (sameBuilding.length ? sameBuilding : rows).map((row) => row.supervisor);
          sectionPeopleLoaded = true;
        } catch (error) {
          sectionPeopleError.value = String(error?.message || "工程师目录读取失败");
        } finally {
          sectionPeopleLoading.value = false;
        }
      }

      function isSectionPersonColumn(column) {
        const label = normalizeHeaderLabel(column?.label);
        return !label.includes("执行方") && ["跟进人", "执行人", "随工人", "参与人", "讲师"].some((word) => label.includes(word));
      }

      function sectionPersonActive(row, key, name) {
        return hasPersonNameValue(row.cells[key], name);
      }

      function toggleSectionPerson(row, key, name) {
        if (!sectionEditingDisabled.value) row.cells[key] = togglePersonNameValue(row.cells[key], name);
      }

      function addSectionRow(section) {
        if (sectionEditingDisabled.value) return;
        form.value.sections[section.name].push({ cells: Object.fromEntries(section.columns.map((column) => [column.key, ""])) });
      }

      function removeSectionRow(name, index) {
        if (!sectionEditingDisabled.value) form.value.sections[name]?.splice(index, 1);
      }

      function fillSectionPeople(section) {
        if (sectionEditingDisabled.value) return;
        const column = section.columns.find(isSectionPersonColumn);
        const names = selectedSectionPeople.value[section.name] || [];
        if (!column || !names.length) return;
        for (const row of form.value.sections[section.name] || []) {
          if (Object.values(row.cells).some((value) => String(value || "").trim())) {
            row.cells[column.key] = joinPersonNames(names);
          }
        }
      }

      const batchText = computed(() => {
        const date = dutyDate.value || state.value.batch.duty_date || "-";
        const shift = shiftTextFromCode(dutyShift.value || state.value.batch.duty_shift || "");
        return `${date} ${shift}`;
      });
      const hasUnsavedChanges = computed(() => (
        String(form.value.current_people_text || "").trim() !== String(state.value.selection.current_people_text || "").trim()
        || String(form.value.next_people_text || "").trim() !== String(state.value.selection.next_people_text || "").trim()
        || String(form.value.long_day_people_text || "").trim() !== String(state.value.selection.long_day_people_text || "").trim()
        || JSON.stringify(buildDutyFocusPayload(form.value.duty_focus)) !== JSON.stringify(buildDutyFocusPayload(state.value.duty_focus))
        || JSON.stringify(form.value.training_rows) !== JSON.stringify(state.value.training_rows)
        || JSON.stringify(form.value.sections) !== JSON.stringify(state.value.sections)
      ));
      const canPrintDutyFocus = computed(() => {
        if (state.value.historical && state.value.duty_focus?.image_status?.available && !hasUnsavedChanges.value) return true;
        const people = Array.isArray(state.value.duty_focus?.signature_directory?.people)
          ? state.value.duty_focus.signature_directory.people
          : [];
        const available = new Set(people.filter((item) => item.available).map((item) => String(item.selection_id || "")));
        const signatures = form.value.duty_focus?.signatures || {};
        return ["handover", "takeover"].every((slot) => available.has(String(signatures?.[slot]?.selection_id || "")));
      });
      const availableDutyFocusSignaturePeople = computed(() => {
        const people = Array.isArray(state.value.duty_focus?.signature_directory?.people)
          ? state.value.duty_focus.signature_directory.people
          : [];
        return people.filter((person) => Boolean(person?.available));
      });
      const dutyFocusPrintReason = computed(() => {
        if (canPrintDutyFocus.value) return "";
        const signatures = form.value.duty_focus?.signatures || {};
        const missing = [];
        if (!String(signatures?.handover?.selection_id || "").trim()) missing.push("交班签名");
        if (!String(signatures?.takeover?.selection_id || "").trim()) missing.push("接班签名");
        return missing.length ? `${missing.join("、")}未选择` : "所选签名不可用，请刷新签名";
      });
      const dutyFocusImageNeedsRefresh = computed(() => (
        hasUnsavedChanges.value
        || !Boolean(state.value.duty_focus?.image_status?.current)
        || !String(dutyFocusImageUrl.value || "").trim()
      ));
      const dutyFocusImageStatusText = computed(() => {
        if (hasUnsavedChanges.value) return "页面已修改，图片待更新";
        if (dutyFocusImageLoading.value) return "正在生成";
        if (state.value.duty_focus?.image_status?.current && dutyFocusImageUrl.value) return "图片已更新";
        if (state.value.duty_focus?.image_status?.available) return "图片已过期";
        return "图片未生成";
      });

      function applyState(raw, { keepTrainingPreview = false } = {}) {
        const normalized = normalizeStationHState(raw || {});
        const nextBatchKey = String(
          normalized.batch.batch_key
          || `${normalized.batch.duty_date || ""}|${normalized.batch.duty_shift || ""}`,
        ).trim();
        const currentBatchKey = String(
          state.value.batch.batch_key
          || `${state.value.batch.duty_date || ""}|${state.value.batch.duty_shift || ""}`,
        ).trim();
        if (currentBatchKey && nextBatchKey && currentBatchKey !== nextBatchKey) {
          attachmentRecordUrl.value = "";
          replaceDutyFocusImageUrl("");
          clearSignaturePreview("handover");
          clearSignaturePreview("takeover");
          dutyFocusImageError.value = "";
          dutyFocusImageAttemptedBatchKey = "";
          signatureSearch.value = { handover: "", takeover: "" };
          signaturePickerOpen.value = { handover: false, takeover: false };
          signaturePickerActive.value = { handover: 0, takeover: 0 };
        }
        if (keepTrainingPreview && nextBatchKey && nextBatchKey === currentBatchKey) {
          const savedIds = new Set(normalized.training_rows.map((row) => row.row_id));
          const previewIds = new Set(state.value.training_preview_row_ids);
          const deletedIds = new Set(normalized.deleted_training_row_ids);
          const retained = state.value.training_rows.filter((row) =>
            previewIds.has(row.row_id) && !savedIds.has(row.row_id) && !deletedIds.has(row.row_id));
          normalized.training_rows = appendTrainingRows(normalized.training_rows, retained);
          normalized.training_preview_row_ids = retained.map((row) => row.row_id);
        }
        state.value = normalized;
        selectedSectionPeople.value = Object.fromEntries(normalized.section_schema.map((section) => [section.name, []]));
        if (normalized.batch.duty_date) dutyDate.value = normalized.batch.duty_date;
        if (["day", "night"].includes(normalized.batch.duty_shift)) dutyShift.value = normalized.batch.duty_shift;
        form.value = {
          current_people_text: normalized.selection.current_people_text,
          next_people_text: normalized.selection.next_people_text,
          long_day_people_text: normalized.selection.long_day_people_text,
          duty_focus: cloneStationHDutyFocus(normalized.duty_focus),
          training_rows: cloneDeep(normalized.training_rows),
          sections: cloneDeep(normalized.sections),
        };
        scheduleStationHCandidateRefresh(normalized);
        scheduleDutyFocusImagePreview(normalized);
        scheduleSignaturePreviews();
      }

      function replaceDutyFocusImageUrl(nextUrl) {
        const previous = String(dutyFocusImageUrl.value || "").trim();
        if (previous && previous !== nextUrl) URL.revokeObjectURL(previous);
        dutyFocusImageUrl.value = String(nextUrl || "");
      }

      function clearSignaturePreview(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        const previous = String(signaturePreviewUrls.value[targetSlot] || "").trim();
        if (previous) URL.revokeObjectURL(previous);
        signaturePreviewUrls.value = { ...signaturePreviewUrls.value, [targetSlot]: "" };
        signaturePreviewLoading.value = { ...signaturePreviewLoading.value, [targetSlot]: false };
        signaturePreviewErrors.value = { ...signaturePreviewErrors.value, [targetSlot]: "" };
        signaturePreviewKeys[targetSlot] = "";
      }

      async function loadSignaturePreview(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        const signature = form.value.duty_focus?.signatures?.[targetSlot] || {};
        const selectionId = String(signature.selection_id || "").trim();
        const revision = String(signature.signature_revision || "").trim();
        const previewKey = `${selectionId}:${revision}`;
        if (!selectionId) {
          clearSignaturePreview(targetSlot);
          return;
        }
        if (
          signaturePreviewKeys[targetSlot] === previewKey
          && (signaturePreviewUrls.value[targetSlot] || signaturePreviewLoading.value[targetSlot])
        ) return;
        clearSignaturePreview(targetSlot);
        signaturePreviewKeys[targetSlot] = previewKey;
        signaturePreviewLoading.value = { ...signaturePreviewLoading.value, [targetSlot]: true };
        try {
          const blob = await downloadHandoverReviewStationHSignaturePreviewApi(selectionId);
          const current = form.value.duty_focus?.signatures?.[targetSlot] || {};
          const currentKey = `${String(current.selection_id || "").trim()}:${String(current.signature_revision || "").trim()}`;
          if (currentKey !== previewKey) return;
          const previousUrl = String(signaturePreviewUrls.value[targetSlot] || "").trim();
          if (previousUrl) URL.revokeObjectURL(previousUrl);
          signaturePreviewUrls.value = {
            ...signaturePreviewUrls.value,
            [targetSlot]: URL.createObjectURL(blob),
          };
        } catch (error) {
          if (signaturePreviewKeys[targetSlot] !== previewKey) return;
          signaturePreviewErrors.value = {
            ...signaturePreviewErrors.value,
            [targetSlot]: String(error?.message || error || "签名加载失败"),
          };
        } finally {
          if (signaturePreviewKeys[targetSlot] === previewKey) {
            signaturePreviewLoading.value = { ...signaturePreviewLoading.value, [targetSlot]: false };
          }
        }
      }

      function scheduleSignaturePreviews() {
        Promise.resolve().then(() => {
          void loadSignaturePreview("handover");
          void loadSignaturePreview("takeover");
        });
      }

      function scheduleDutyFocusImagePreview(normalized) {
        const batch = normalized?.batch && typeof normalized.batch === "object" ? normalized.batch : {};
        const batchKey = String(batch.batch_key || `${batch.duty_date || ""}|${batch.duty_shift || ""}`).trim();
        const imageStatus = normalized?.duty_focus?.image_status || {};
        const canLoadExisting = Boolean(imageStatus.current || (normalized?.historical && imageStatus.available));
        const canGenerate = !normalized?.historical && Boolean(normalized?.duty_focus?.print_ready);
        if (!batchKey || dutyFocusImageAttemptedBatchKey === batchKey || (!canLoadExisting && !canGenerate)) return;
        dutyFocusImageAttemptedBatchKey = batchKey;
        Promise.resolve().then(() => ensureDutyFocusImage({ force: false, silent: true }));
      }

      function scheduleStationHCandidateRefresh(normalized) {
        const source = normalized?.candidate_source && typeof normalized.candidate_source === "object"
          ? normalized.candidate_source
          : {};
        const batch = normalized?.batch && typeof normalized.batch === "object" ? normalized.batch : {};
        const batchKey = String(batch.batch_key || `${batch.duty_date || ""}|${batch.duty_shift || ""}`);
        if (stationHCandidateBatchKey !== batchKey) {
          stationHCandidateBatchKey = batchKey;
          stationHCandidateRetryCount = 0;
          if (stationHCandidateRefreshTimer !== null) {
            window.clearTimeout(stationHCandidateRefreshTimer);
            stationHRefreshTimers.delete(stationHCandidateRefreshTimer);
            stationHCandidateRefreshTimer = null;
          }
        }
        if (!source.refresh_pending) {
          stationHCandidateRetryCount = 0;
          if (stationHCandidateRefreshTimer !== null) {
            window.clearTimeout(stationHCandidateRefreshTimer);
            stationHRefreshTimers.delete(stationHCandidateRefreshTimer);
            stationHCandidateRefreshTimer = null;
          }
          return;
        }
        if (stationHCandidateRefreshTimer !== null || stationHCandidateRetryCount >= 30) return;
        stationHCandidateRetryCount += 1;
        const delay = Math.max(1000, Number.parseInt(String(source.retry_after_ms || 4000), 10) || 4000);
        const timer = window.setTimeout(() => {
          stationHRefreshTimers.delete(timer);
          stationHCandidateRefreshTimer = null;
          void refreshStatus({ background: true, forceCurrent: !routeHadExplicitDuty });
        }, delay);
        stationHCandidateRefreshTimer = timer;
        stationHRefreshTimers.add(timer);
      }

      function buildContextPayload() {
        return {
          duty_date: dutyDate.value || state.value.batch.duty_date || "",
          duty_shift: dutyShift.value || state.value.batch.duty_shift || "",
        };
      }

      function buildDutyFocusPayload(value = {}) {
        const normalized = normalizeStationHDutyFocus(value || {});
        return {
          date_text: dutyDate.value || normalized.date_text || state.value.batch.duty_date || "",
          shift: dutyShift.value || normalized.shift || state.value.batch.duty_shift || "",
          rows: normalized.rows.map((row) => ({
            building: row.building,
            modes: { ...row.modes },
            change_note: String(row.change_note || "").trim(),
          })),
          checks: { ...normalized.checks },
          signatures: {
            handover: { ...normalized.signatures.handover },
            takeover: { ...normalized.signatures.takeover },
          },
          auto_source: {
            ...(normalized.auto_source && typeof normalized.auto_source === "object"
              ? normalized.auto_source
              : {}),
          },
        };
      }

      async function refreshStatus({ background = false, forceCurrent = false, includeSelectedDuty = false } = {}) {
        if (background && (loading.value || saving.value || trainingRefreshing.value || attachmentUploading.value
          || hasUnsavedChanges.value || operatingSaving.value || operatingDirty.value)) return;
        if (!background && !includeSelectedDuty && !await saveOperatingReadings()) return;
        const requestSeq = ++stationHRequestSeq;
        if (!background) {
          loading.value = true;
          errorText.value = "";
        }
        try {
          const response = await getHandoverReviewStationHStatusApi({
            ...((routeHadExplicitDuty || includeSelectedDuty) && !forceCurrent ? buildContextPayload() : {}),
            _t: Date.now(),
          });
          if (requestSeq !== stationHRequestSeq) return;
          if (background && (saving.value || attachmentUploading.value || hasUnsavedChanges.value
            || operatingSaving.value || operatingDirty.value)) return;
          applyState(response);
          operatingLoadError.value = String(response?.operating_readings?.error || "");
          operatingBaseline.value = operatingResponseValues(response?.operating_readings);
          operatingValues.value = { ...operatingBaseline.value };
          operatingInvalid.value = {};
          operatingSaveError.value = "";
          if (!background) statusText.value = "H楼人员选择已刷新";
        } catch (error) {
          if (requestSeq !== stationHRequestSeq) return;
          if (!background) {
            errorText.value = String(error?.message || error || "读取H楼人员选择失败");
            statusText.value = "";
          }
        } finally {
          if (!background && requestSeq === stationHRequestSeq) loading.value = false;
        }
      }

      function onDutyChange() {
        if (operatingSaving.value || ((hasUnsavedChanges.value || operatingDirty.value)
          && !window.confirm("有未保存内容，是否放弃修改并切换班次？"))) {
          dutyDate.value = state.value.batch.duty_date;
          dutyShift.value = state.value.batch.duty_shift;
          return;
        }
        routeHadExplicitDuty = true;
        syncReviewSelectionToUrl({ dutyDate: dutyDate.value, dutyShift: dutyShift.value });
        void refreshStatus({ forceCurrent: false, includeSelectedDuty: true });
      }

      function clearStationHRefreshTimers() {
        stationHRefreshTimers.forEach((timer) => window.clearTimeout(timer));
        stationHRefreshTimers.clear();
      }

      function millisecondsUntilNextHandoverBoundary(now = new Date()) {
        const candidates = [9, 18].map((hour) => {
          const target = new Date(now.getTime());
          target.setHours(hour, 0, 30, 0);
          if (target.getTime() <= now.getTime()) {
            target.setDate(target.getDate() + 1);
          }
          return target.getTime() - now.getTime();
        });
        return Math.max(1000, Math.min(...candidates));
      }

      function scheduleStationHBoundaryRefresh() {
        if (routeHadExplicitDuty) return;
        const delay = millisecondsUntilNextHandoverBoundary();
        const timer = window.setTimeout(() => {
          stationHRefreshTimers.delete(timer);
          if (routeHadExplicitDuty) return;
          void refreshStatus({ background: true, forceCurrent: true });
          const recheckTimer = window.setTimeout(() => {
            stationHRefreshTimers.delete(recheckTimer);
            if (routeHadExplicitDuty) return;
            void refreshStatus({ background: true, forceCurrent: true });
            scheduleStationHBoundaryRefresh();
          }, 5 * 60 * 1000);
          stationHRefreshTimers.add(recheckTimer);
        }, delay);
        stationHRefreshTimers.add(timer);
      }

      function hasName(value, name) {
        return hasPersonNameValue(value, name);
      }

      function togglePerson(field, name) {
        const key = String(field || "").trim();
        if (!Object.prototype.hasOwnProperty.call(form.value, key)) return;
        form.value[key] = togglePersonNameValue(form.value[key], name);
      }

      function filteredDutyFocusSignaturePeople(slot) {
        const targetSlot = String(slot || "").trim();
        const tokens = String(signatureSearch.value[targetSlot] || "")
          .normalize("NFKC")
          .trim()
          .toLocaleLowerCase()
          .split(/[\s、,，/\\]+/)
          .map((item) => item.replace(/[·•_\-]/g, ""))
          .filter(Boolean);
        return availableDutyFocusSignaturePeople.value.filter((person) => {
          if (!tokens.length) return true;
          const searchable = [
            person.name,
            person.employee_no,
            person.building,
            person.role,
            person.source_label,
          ].map((value) => String(value || "").normalize("NFKC").toLocaleLowerCase().replace(/[\s·•、,，/\\_\-]+/g, ""))
            .join("|");
          return tokens.every((token) => searchable.includes(token));
        });
      }

      function signaturePersonMeta(person) {
        if (!person || typeof person !== "object") return "";
        return [person.building, person.role, person.employee_no ? `工号 ${person.employee_no}` : ""]
          .map((value) => String(value || "").trim())
          .filter(Boolean)
          .join(" · ") || "未标注楼栋和岗位";
      }

      function selectedDutyFocusSignaturePerson(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return null;
        const selectionId = String(form.value.duty_focus?.signatures?.[targetSlot]?.selection_id || "").trim();
        return availableDutyFocusSignaturePeople.value.find(
          (person) => String(person.selection_id || "") === selectionId,
        ) || null;
      }

      function setSignaturePickerActive(slot, index) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        const length = filteredDutyFocusSignaturePeople(targetSlot).length;
        const nextIndex = length ? Math.max(0, Math.min(Number(index) || 0, length - 1)) : 0;
        signaturePickerActive.value = { ...signaturePickerActive.value, [targetSlot]: nextIndex };
        window.requestAnimationFrame(() => {
          const option = document.getElementById(`${targetSlot}-signature-option-${nextIndex}`);
          option?.scrollIntoView({ block: "nearest" });
        });
      }

      function openSignaturePicker(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        signaturePickerOpen.value = { ...signaturePickerOpen.value, [targetSlot]: true };
        const selectedId = String(form.value.duty_focus?.signatures?.[targetSlot]?.selection_id || "").trim();
        const selectedIndex = filteredDutyFocusSignaturePeople(targetSlot).findIndex(
          (person) => String(person.selection_id || "") === selectedId,
        );
        setSignaturePickerActive(targetSlot, selectedIndex >= 0 ? selectedIndex : 0);
      }

      function closeSignaturePicker(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        signaturePickerOpen.value = { ...signaturePickerOpen.value, [targetSlot]: false };
      }

      function closeSignaturePickerOnBlur(slot, event) {
        const currentTarget = event?.currentTarget;
        const relatedTarget = event?.relatedTarget;
        if (currentTarget && relatedTarget && currentTarget.contains(relatedTarget)) return;
        closeSignaturePicker(slot);
      }

      function onSignatureSearchInput(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        signaturePickerOpen.value = { ...signaturePickerOpen.value, [targetSlot]: true };
        setSignaturePickerActive(targetSlot, 0);
      }

      function moveSignaturePickerActive(slot, delta) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        const people = filteredDutyFocusSignaturePeople(targetSlot);
        if (!people.length) return;
        if (!signaturePickerOpen.value[targetSlot]) {
          openSignaturePicker(targetSlot);
          return;
        }
        const current = Number(signaturePickerActive.value[targetSlot]) || 0;
        const next = (current + Number(delta || 0) + people.length) % people.length;
        setSignaturePickerActive(targetSlot, next);
      }

      function selectActiveDutyFocusSignature(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        if (!signaturePickerOpen.value[targetSlot]) {
          openSignaturePicker(targetSlot);
          return;
        }
        const people = filteredDutyFocusSignaturePeople(targetSlot);
        const person = people[Number(signaturePickerActive.value[targetSlot]) || 0];
        if (person) selectDutyFocusSignature(targetSlot, person);
      }

      function selectDutyFocusSignature(slot, selectedPerson = null) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        const person = selectedPerson && selectedPerson.available ? selectedPerson : null;
        form.value.duty_focus.signatures[targetSlot] = person
          ? {
            selection_id: String(person.selection_id || ""),
            table_id: String(person.table_id || ""),
            record_id: String(person.record_id || ""),
            name: String(person.name || ""),
            signature_revision: String(person.signature_revision || ""),
            match_source: "manual",
          }
          : { selection_id: "", table_id: "", record_id: "", name: "", signature_revision: "", match_source: "manual" };
        signatureSearch.value = { ...signatureSearch.value, [targetSlot]: "" };
        closeSignaturePicker(targetSlot);
        void loadSignaturePreview(targetSlot);
      }

      function clearDutyFocusSignature(slot) {
        const targetSlot = String(slot || "").trim();
        if (!["handover", "takeover"].includes(targetSlot)) return;
        selectDutyFocusSignature(targetSlot, null);
        signaturePickerOpen.value = { ...signaturePickerOpen.value, [targetSlot]: true };
        setSignaturePickerActive(targetSlot, 0);
      }

      async function saveSelection(options = {}) {
        const silent = Boolean(options?.silent);
        const previewOnly = Boolean(options?.previewOnly);
        if (!await saveOperatingReadings()) return false;
        saving.value = true;
        errorText.value = "";
        if (!silent) statusText.value = "正在保存H楼审核内容...";
        try {
          const sectionsChanged = JSON.stringify(form.value.sections) !== JSON.stringify(state.value.sections);
          const trainingIds = new Set(form.value.training_rows.map((row) => row.row_id));
          const deletedTrainingIds = state.value.training_rows.map((row) => row.row_id).filter((id) => !trainingIds.has(id));
          const baselineTraining = new Map(state.value.training_rows.map((row) => [row.row_id, JSON.stringify(row)]));
          const uneditedTrainingIds = form.value.training_rows
            .filter((row) => baselineTraining.get(row.row_id) === JSON.stringify(row)).map((row) => row.row_id);
          const previewIds = new Set(state.value.training_preview_row_ids);
          const response = await saveHandoverReviewStationHApi({
            ...buildContextPayload(),
            ...(previewOnly ? {
              training_preview_only: true,
              training_rows: form.value.training_rows.filter((row) => previewIds.has(row.row_id)),
            } : {
              current_people_text: form.value.current_people_text,
              next_people_text: form.value.next_people_text,
              long_day_people_text: form.value.long_day_people_text,
              duty_focus: buildDutyFocusPayload(form.value.duty_focus),
              training_rows: form.value.training_rows,
              ...(deletedTrainingIds.length ? { deleted_training_row_ids: deletedTrainingIds } : {}),
              ...(uneditedTrainingIds.length ? { unedited_training_row_ids: uneditedTrainingIds } : {}),
              ...(sectionsChanged ? { sections: form.value.sections, base_sections_revision: state.value.sections_revision } : {}),
            }),
          });
          applyState(response);
          if (!silent) statusText.value = "H楼审核内容已保存。";
          return true;
        } catch (error) {
          errorText.value = String(error?.message || error || "保存H楼人员选择失败");
          statusText.value = "";
          return false;
        } finally {
          saving.value = false;
        }
      }

      async function uploadStationHAttachment() {
        if (!canUploadAttachment.value) return;
        attachmentUploading.value = true;
        errorText.value = "";
        statusText.value = "正在保存并生成H楼附件...";
        try {
          if (!await saveOperatingReadings()) {
            statusText.value = "";
            return;
          }
          if (hasUnsavedChanges.value || !state.value.saved) {
            if (!await saveSelection({ silent: true })) return;
          } else if (state.value.training_preview_row_ids.length) {
            if (!await saveSelection({ silent: true, previewOnly: true })) return;
          }
          const response = await uploadHandoverReviewStationHApi(buildContextPayload());
          const jobId = response?.job?.job_id;
          if (!jobId) throw new Error("未能提交H楼附件上传任务");
          statusText.value = "正在生成并上传H楼附件...";
          const job = await waitForBackgroundJob(jobId, getJobApi, { timeoutMs: 10 * 60 * 1000 });
          if (!job) {
            statusText.value = "已提交H楼附件上传，可在任务面板查看进度。";
            return;
          }
          const result = job.result || {};
          if (!result.record_url || !["success", "partial_failed"].includes(result.status)) {
            throw new Error(job.error || result.error || "H楼附件上传未完成");
          }
          attachmentRecordUrl.value = result.record_url;
          statusText.value = ["H楼交接班文件已上传", result.warning].filter(Boolean).join("；");
          if (result.status === "partial_failed") errorText.value = `值班关注点图片未更新：${result.error || "请检查签名后重试"}`;
        } catch (error) {
          statusText.value = "";
          errorText.value = String(error?.message || error || "H楼附件上传失败");
        } finally {
          attachmentUploading.value = false;
        }
      }

      async function refreshSignatures() {
        if (hasUnsavedChanges.value) {
          const saved = await saveSelection({ silent: true });
          if (!saved) return;
        }
        signatureRefreshing.value = true;
        errorText.value = "";
        statusText.value = "正在读取两张签名表...";
        try {
          const response = await refreshHandoverReviewStationHSignaturesApi(buildContextPayload());
          applyState(response, { keepTrainingPreview: true });
          const count = Number.parseInt(String(response?.signature_refresh?.count || 0), 10) || 0;
          statusText.value = `签名目录已刷新，共读取 ${count} 位人员。`;
        } catch (error) {
          errorText.value = String(error?.message || error || "刷新签名失败");
          statusText.value = "";
        } finally {
          signatureRefreshing.value = false;
        }
      }

      function addTrainingRow() {
        form.value.training_rows.push({ row_id: `manual-training:${Date.now()}:${Math.random()}`, cells: {
          B: "", D: "17：30-18：00", E: "理论", F: "", G: "",
        } });
      }

      async function refreshTraining() {
        if (loading.value || saving.value || trainingRefreshing.value) return;
        trainingRefreshing.value = true;
        try {
          if (!await saveSelection({ silent: true })) return;
          const context = buildContextPayload();
          const batchKey = `${context.duty_date}|${context.duty_shift}`;
          const response = await refreshHandoverReviewStationHTrainingApi(context);
          if (response.batch_key !== batchKey || `${dutyDate.value}|${dutyShift.value}` !== batchKey) return;
          const previousCount = form.value.training_rows.length;
          form.value.training_rows = appendTrainingRows(form.value.training_rows, response.training_rows);
          const added = form.value.training_rows.length - previousCount;
          if (!await saveSelection({ silent: true })) return;
          statusText.value = `培训已刷新，新增 ${added} 条，原有内容已保留`;
        } catch (error) {
          errorText.value = String(error?.message || error || "刷新培训失败，已保留原有内容");
        } finally {
          trainingRefreshing.value = false;
        }
      }

      async function ensureDutyFocusImage({ force = false, silent = false } = {}) {
        if (dutyFocusImageLoading.value || attachmentUploading.value) return false;
        const context = buildContextPayload();
        const stillSelected = () => context.duty_date === dutyDate.value && context.duty_shift === dutyShift.value;
        const hasCurrentImage = Boolean(state.value.duty_focus?.image_status?.current
          || (state.value.historical && state.value.duty_focus?.image_status?.available));
        if ((force || !hasCurrentImage) && !canPrintDutyFocus.value) {
          const message = dutyFocusPrintReason.value || "签名不完整，暂不能生成图片";
          dutyFocusImageError.value = message;
          if (!silent) errorText.value = message;
          return false;
        }
        dutyFocusImageLoading.value = true;
        dutyFocusImageError.value = "";
        if (!silent) {
          errorText.value = "";
          statusText.value = "正在保存并生成签名后的表格图片...";
        }
        try {
          if (force && hasUnsavedChanges.value) {
            const saved = await saveSelection({ silent: true });
            if (!saved) return false;
          }
          if (force || !hasCurrentImage) {
            const generated = await regenerateHandoverReviewStationHDutyFocusImageApi({
              ...context,
              force,
            });
            if (!stillSelected()) return false;
            state.value.duty_focus.image_status = normalizeStationHDutyFocusImageStatus(generated || {});
          }
          const imageBlob = await downloadHandoverReviewStationHDutyFocusImageApi({
            ...context,
            _t: Date.now(),
          });
          if (!stillSelected()) return false;
          replaceDutyFocusImageUrl(URL.createObjectURL(imageBlob));
          if (!silent) statusText.value = "值班关注点成品图片已更新。";
          return true;
        } catch (error) {
          if (!stillSelected()) return false;
          const message = String(error?.message || error || "生成值班关注点图片失败");
          dutyFocusImageError.value = message;
          if (!silent) {
            errorText.value = message;
            statusText.value = "";
          }
          return false;
        } finally {
          dutyFocusImageLoading.value = false;
        }
      }

      async function regenerateDutyFocusImage() {
        return ensureDutyFocusImage({ force: true, silent: false });
      }

      function cleanupDutyFocusPrintFrame() {
        if (dutyFocusPrintCleanupTimer) {
          window.clearTimeout(dutyFocusPrintCleanupTimer);
          dutyFocusPrintCleanupTimer = null;
        }
        if (dutyFocusPrintFrame?.isConnected) dutyFocusPrintFrame.remove();
        dutyFocusPrintFrame = null;
      }

      function printDutyFocusImage(imageUrl, title = "值班关注点", { landscape = false } = {}) {
        const normalizedUrl = String(imageUrl || "").trim();
        const docTitle = String(title || "值班关注点").trim();
        if (!normalizedUrl) return Promise.reject(new Error(`${docTitle}成品图片尚未生成`));
        const orientation = landscape ? "landscape" : "portrait";
        const [width, height, imageWidth, imageHeight, padding] = landscape
          ? [296, 209, 296, 209, 0]
          : [210, 297, 194, 281, 8];
        cleanupDutyFocusPrintFrame();
        return new Promise((resolve, reject) => {
          const frame = document.createElement("iframe");
          frame.setAttribute("aria-hidden", "true");
          frame.setAttribute("tabindex", "-1");
          frame.style.position = "fixed";
          frame.style.left = "-10000px";
          frame.style.top = "0";
          frame.style.width = `${width}mm`;
          frame.style.height = `${height}mm`;
          frame.style.border = "0";
          frame.style.opacity = "0";
          frame.style.pointerEvents = "none";
          document.body.appendChild(frame);
          dutyFocusPrintFrame = frame;

          const printDocument = frame.contentDocument;
          const printWindow = frame.contentWindow;
          if (!printDocument || !printWindow) {
            cleanupDutyFocusPrintFrame();
            reject(new Error("浏览器未能初始化打印页面"));
            return;
          }
          printDocument.open();
          printDocument.write(`<!doctype html>
<html lang="zh-CN">
  <head>
    <meta charset="utf-8" />
    <title>${docTitle}</title>
    <style>
      @page { size: A4 ${orientation}; margin: 0; }
      * { box-sizing: border-box; }
      html, body { width: ${width}mm; min-height: ${height}mm; margin: 0; padding: 0; background: #fff; }
      body { display: flex; align-items: center; justify-content: center; padding: ${padding}mm; }
      img { display: block; width: ${imageWidth}mm; height: ${imageHeight}mm; object-fit: contain; }
    </style>
  </head>
  <body><img id="duty-focus-print-image" alt="${docTitle}" /></body>
</html>`);
          printDocument.close();
          printDocument.title = `${docTitle}_${dutyDate.value || ""}_${dutyShift.value || ""}`;
          const image = printDocument.getElementById("duty-focus-print-image");
          if (!image) {
            cleanupDutyFocusPrintFrame();
            reject(new Error("打印页面缺少值班关注点图片"));
            return;
          }

          let launched = false;
          const loadTimeout = window.setTimeout(() => {
            if (launched) return;
            cleanupDutyFocusPrintFrame();
            reject(new Error("值班关注点图片加载超时，未调用打印"));
          }, 30000);
          image.onerror = () => {
            if (launched) return;
            window.clearTimeout(loadTimeout);
            cleanupDutyFocusPrintFrame();
            reject(new Error("值班关注点图片加载失败，未调用打印"));
          };
          image.onload = () => {
            if (launched) return;
            launched = true;
            window.clearTimeout(loadTimeout);
            printWindow.addEventListener("afterprint", cleanupDutyFocusPrintFrame, { once: true });
            dutyFocusPrintCleanupTimer = window.setTimeout(cleanupDutyFocusPrintFrame, 5 * 60 * 1000);
            printWindow.requestAnimationFrame(() => {
              printWindow.requestAnimationFrame(() => {
                try {
                  printWindow.focus();
                  printWindow.print();
                  resolve();
                } catch (error) {
                  cleanupDutyFocusPrintFrame();
                  reject(error);
                }
              });
            });
          };
          image.src = normalizedUrl;
        });
      }

      async function printDutyFocus() {
        if (!canPrintDutyFocus.value) {
          errorText.value = dutyFocusPrintReason.value || "签名不完整，暂不能打印";
          return;
        }
        printing.value = true;
        errorText.value = "";
        statusText.value = "正在准备最新值班关注点图片并调用打印...";
        try {
          const forceRegenerate = hasUnsavedChanges.value
            || !(state.value.duty_focus?.image_status?.current
              || (state.value.historical && state.value.duty_focus?.image_status?.available));
          const ready = await ensureDutyFocusImage({ force: forceRegenerate, silent: true });
          if (!ready || !dutyFocusImageUrl.value) {
            throw new Error(
              dutyFocusImageError.value
              || errorText.value
              || "值班关注点成品图片准备失败",
            );
          }
          await printDutyFocusImage(dutyFocusImageUrl.value);
          statusText.value = "已调用浏览器打印，可在系统打印窗口中确认。";
        } catch (error) {
          cleanupDutyFocusPrintFrame();
          errorText.value = String(error?.message || error || "调用值班关注点打印失败");
          statusText.value = "";
        } finally {
          printing.value = false;
        }
      }

      async function printHandoverLog() {
        if (printing.value || attachmentUploading.value) return;
        printing.value = true;
        errorText.value = "";
        statusText.value = "正在生成排好版的交接班日志并调用打印...";
        let objectUrl = "";
        try {
          if (hasUnsavedChanges.value) {
            const saved = await saveSelection({ silent: true });
            if (!saved) {
              statusText.value = "";
              return;
            }
          }
          const blob = await downloadHandoverReviewStationHHandoverLogPrintApi({
            duty_date: dutyDate.value,
            duty_shift: dutyShift.value,
            _t: Date.now(),
          });
          objectUrl = URL.createObjectURL(blob);
          await printDutyFocusImage(objectUrl, "交接班日志", { landscape: true });
          statusText.value = "已调用浏览器打印，可在系统打印窗口中确认。";
        } catch (error) {
          cleanupDutyFocusPrintFrame();
          errorText.value = String(error?.message || error || "调用交接班日志打印失败");
          statusText.value = "";
        } finally {
          if (objectUrl) window.setTimeout(() => URL.revokeObjectURL(objectUrl), 60000);
          printing.value = false;
        }
      }

      onMounted(() => {
        void refreshStatus();
        scheduleStationHBoundaryRefresh();
      });

      onBeforeUnmount(() => {
        clearStationHRefreshTimers();
        replaceDutyFocusImageUrl("");
        cleanupDutyFocusPrintFrame();
        clearSignaturePreview("handover");
        clearSignaturePreview("takeover");
      });

      return {
        loading,
        saving,
        attachmentUploading,
        attachmentRecordUrl,
        canUploadAttachment,
        uploadStationHAttachment,
        operatingGroups: STATION_H_OPERATING_GROUPS,
        operatingValues,
        operatingSaving,
        operatingDirty,
        operatingLoadError,
        operatingSaveError,
        setOperatingReading,
        saveOperatingReadings,
        signatureRefreshing,
        trainingRefreshing,
        trainingColumns: TRAINING_COLUMNS,
        refreshTraining,
        addTrainingRow,
        sectionEditingDisabled,
        defaultAttentionExecutor,
        hasAttentionDescription,
        sectionPeople,
        sectionPeopleLoading,
        sectionPeopleError,
        selectedSectionPeople,
        loadSectionPeople,
        isSectionPersonColumn,
        sectionPersonActive,
        toggleSectionPerson,
        addSectionRow,
        removeSectionRow,
        fillSectionPeople,
        signatureSearch,
        signaturePickerOpen,
        signaturePickerActive,
        availableDutyFocusSignaturePeople,
        printing,
        dutyFocusImageLoading,
        dutyFocusImageUrl,
        dutyFocusImageError,
        signaturePreviewUrls,
        signaturePreviewLoading,
        signaturePreviewErrors,
        errorText,
        statusText,
        dutyDate,
        dutyShift,
        state,
        form,
        batchText,
        canPrintDutyFocus,
        dutyFocusPrintReason,
        dutyFocusImageNeedsRefresh,
        dutyFocusImageStatusText,
        refreshStatus,
        refreshSignatures,
        regenerateDutyFocusImage,
        printDutyFocus,
        printHandoverLog,
        saveSelection,
        onDutyChange,
        hasName,
        togglePerson,
        filteredDutyFocusSignaturePeople,
        signaturePersonMeta,
        selectedDutyFocusSignaturePerson,
        setSignaturePickerActive,
        openSignaturePicker,
        closeSignaturePicker,
        closeSignaturePickerOnBlur,
        onSignatureSearchInput,
        moveSignaturePickerActive,
        selectActiveDutyFocusSignature,
        selectDutyFocusSignature,
        clearDutyFocusSignature,
      };
    },
    template: HANDOVER_REVIEW_STATION_H_TEMPLATE,
  }).mount("#app");
}

export function mountHandoverReviewApp(Vue) {
  if (resolveReviewBuildingCode() === "110") {
    mountHandover110StationApp(Vue);
    return;
  }
  if (resolveReviewBuildingCode() === "h") {
    mountHandoverStationHApp(Vue);
    return;
  }
  const { createApp, ref, computed, onMounted, onBeforeUnmount } = Vue;

  createApp({
    setup() {
      const buildingCode = resolveReviewBuildingCode();
      const inspectionPointsQuery = new URLSearchParams(window.location.search);
      inspectionPointsQuery.set("from_review", "1");
      const inspectionPointsUrl = ref("");
      if (["d", "e"].includes(buildingCode)) {
        onMounted(() => {
          void getHandoverInspectionAccessApi(buildingCode).then(result => {
            if (result.allowed === true) {
              inspectionPointsUrl.value = `/handover/review/${buildingCode}/inspection-points?${inspectionPointsQuery}`;
            }
          }).catch(() => {});
        });
      }
      const initialSelection = resolveReviewSelection();
      const activeRouteSelection = ref({
        sessionId: String(initialSelection.sessionId || "").trim(),
        dutyDate: String(initialSelection.dutyDate || "").trim(),
        dutyShift: String(initialSelection.dutyShift || "").trim().toLowerCase(),
      });
      const loading = ref(true);
      const saving = ref(false);
      const downloading = ref(false);
      const capacityDownloading = ref(false);
      const capacityImageSending = ref(false);
      const regenerating = ref(false);
      // This building's artifact job: the gate unlocks only for artifacts_ready plus its own generation_id.
      const attachmentDelivery = ref(emptyAttachmentDelivery());
      const attachmentGenerationId = ref("");
      const preparingDelivery = ref(false);
      const uploadedHandoverSource = ref(null);
      const uploadedCapacitySource = ref(null);
      const confirming = ref(false);
      const retryingCloudSync = ref(false);
      const updatingHistoryCloudSync = ref(false);
      const eventSectionsRefreshing = ref(false);
      const dirty = ref(false);
      const dirtyRegions = ref(emptyDirtyRegions());
      const capacityLinkedDirty = ref(false);
      const needsRefresh = ref(false);
      const errorText = ref("");
      const statusText = ref("");
      const building = ref("");
      const session = ref(null);
      const reviewContext = ref(normalizeReviewContext({}, activeRouteSelection.value));
      const reviewDisplayState = ref(normalizeReviewDisplayState({}));
      const historyState = ref(normalizeHistoryPayload({}, null));
      const documentRef = ref(normalizeDocument({}));
      const batchStatus = ref({
        batch_key: "",
        confirmed_count: 0,
        required_count: 5,
        all_confirmed: false,
        ready_for_followup_upload: false,
        buildings: [],
      });
      const documentHydrating = ref(true);
      const pollTimer = ref(null);
      const heartbeatTimer = ref(null);
      const documentMutationVersion = ref(0);
      const inspectionPressureEdits = new Map();

      function trackInspectionPressure(row, field) {
        const id = session.value?.session_id;
        if (!id || !["D", "E"].includes(String(buildingCode).toUpperCase()) || !row.row_id) return;
        const fields = inspectionPressureEdits.get(id) || new Map();
        fields.set(row.row_id + "/" + field, { at: new Date().toISOString(), value: row[field] });
        inspectionPressureEdits.set(id, fields);
      }
      const documentRevision = ref(0);
      const pollIntervalMs = ref(DEFAULT_POLL_INTERVAL_MS);
      const reviewClientIdentity = ensureReviewClientIdentity();
      const reviewClientId = String(reviewClientIdentity.clientId || "").trim();
      const reviewHolderLabel = String(reviewClientIdentity.holderLabel || "").trim();
      const concurrency = ref(emptyConcurrencyState(0));
      const sharedBlocks = ref({
        outdoor_temperature: normalizeOutdoorTemperatureBlock({}),
        substation_110kv: normalizeSubstation110kvBlock({}),
      });
      const sharedBlockLocks = ref({
        outdoor_temperature: normalizeSharedLockPayload({}, 0),
        substation_110kv: normalizeSharedLockPayload({}, 0),
      });
      const substation110kvDirty = ref(false);
      const substation110kvHeartbeatTimer = ref(null);
      const substation110kvAutoSaveTimer = ref(null);
      const substation110kvPreviewSyncTimer = ref(null);
      const substation110kvIdleReleaseTimer = ref(null);
      const substation110kvDirtyMarked = ref(false);
      const outdoorTemperatureDirty = ref(false);
      const historyLoading = ref(false);
      const historyLoaded = ref(false);
      const historyCacheKey = ref("");
      const documentOmitted = ref(false);
      const engineerDirectoryRows = ref([]);
      const engineerDirectoryLoading = ref(false);
      const engineerDirectoryLoaded = ref(false);
      const engineerDirectoryError = ref("");
      const selectedSectionPeople = ref({});
      const staleRevisionConflict = ref(false);
      const syncingRemoteRevision = ref(false);
      const heldLockSessionId = ref("");
      let latestLoadRequestSeq = 0;
      let latestSubstation110kvSaveSeq = 0;
      let substation110kvLocalVersion = 0;
      let substation110kvAutoSavePromise = null;
      let substation110kvDirtyMarkPromise = Promise.resolve(true);
      let activeLoadController = null;
      let activeMetaControllers = [];
      let backgroundLoadInFlight = false;

      const cloudSyncBusy = computed(() => retryingCloudSync.value || updatingHistoryCloudSync.value);
      const capacitySync = computed(() => {
        const backendCapacity = reviewDisplayState.value?.capacity_sync;
        if (backendCapacity && backendCapacity.status) {
          return {
            ...normalizeCapacitySync(session.value?.capacity_sync || {}),
            status: String(backendCapacity.status || "").trim().toLowerCase() || "failed",
            error: String(backendCapacity.error || "").trim(),
            tracked_cells: Array.isArray(backendCapacity.tracked_cells) && backendCapacity.tracked_cells.length
              ? backendCapacity.tracked_cells
              : normalizeCapacitySync(session.value?.capacity_sync || {}).tracked_cells,
            updated_at: String(backendCapacity.updated_at || "").trim(),
          };
        }
        return normalizeCapacitySync(session.value?.capacity_sync || {});
      });
      const capacityTrackedCellSet = computed(() => new Set(capacitySync.value.tracked_cells || CAPACITY_SYNC_TRACKED_CELLS));
      const substation110kvBlock = computed(() => sharedBlocks.value.substation_110kv || normalizeSubstation110kvBlock({}));
      const substation110kvRenderKey = computed(() => {
        const block = substation110kvBlock.value || {};
        return [
          String(block.batch_key || ""),
          String(block.revision || 0),
          String(block.updated_at || ""),
          String(block.updated_by_building || ""),
        ].join("|");
      });
      const substation110kvLock = computed(() => sharedBlockLocks.value.substation_110kv || normalizeSharedLockPayload({}, substation110kvBlock.value.revision));
      const substation110kvLockedByOther = computed(() => Boolean(substation110kvLock.value?.is_editing_elsewhere));
      const substation110kvReadonly = computed(() => loading.value || saving.value || regenerating.value || substation110kvLockedByOther.value);
      const substation110kvMetaText = computed(() => {
        const block = substation110kvBlock.value;
        const updatedAt = String(block.updated_at || "").trim();
        const updatedBy = String(block.updated_by_building || "").trim();
        if (!updatedAt && !updatedBy) return "本班尚未填写";
        return `最新修改：${updatedAt || "-"} ${updatedBy || ""}`.trim();
      });
      const substation110kvLockText = computed(() => {
        const lock = substation110kvLock.value;
        if (lock?.dirty) {
          const owner = lock.dirty_by_building || lock?.active_editor?.holder_building || "其他楼栋";
          return `${owner} 正在编辑并自动保存中`;
        }
        if (lock?.client_holds_lock) return "本端编辑中";
        const active = lock?.active_editor || {};
        if (lock?.is_editing_elsewhere) {
          return `${active.holder_building || "其他楼栋"} ${active.holder_label || ""} 正在查看/编辑`;
        }
        return "";
      });
      function stopSubstation110kvLocalEditing(message = "", options = {}) {
        const { reloadLatest = false } = options || {};
        clearSubstation110kvAutoSaveTimer();
        clearSubstation110kvPreviewSyncTimer();
        clearSubstation110kvIdleReleaseTimer();
        latestSubstation110kvSaveSeq += 1;
        substation110kvLocalVersion += 1;
        substation110kvDirty.value = false;
        substation110kvDirtyMarked.value = false;
        refreshDirtyFlagFromRegions();
        if (message) {
          statusText.value = message;
          errorText.value = "";
        }
        void releaseSubstation110kvLock();
        if (reloadLatest) {
          void loadReviewData({ background: true });
        }
      }
      function hasReviewDocumentDirty() {
        return Boolean(
          dirtyRegions.value.fixed_blocks
          || dirtyRegions.value.sections
          || dirtyRegions.value.footer_inventory
          || dirtyRegions.value.cooling_pump_pressures
          || dirtyRegions.value.capacity_room_inputs,
        );
      }

      function refreshDirtyFlagFromRegions() {
        dirty.value = hasReviewDocumentDirty() || substation110kvDirty.value;
      }
      const coolingPumpPressureRows = computed(() => documentRef.value?.cooling_pump_pressures?.rows || []);
      const primaryPumpPressureRows = computed(() => documentRef.value?.cooling_pump_pressures?.primary_rows || []);
      const secondaryPumpPressureRows = computed(() => documentRef.value?.cooling_pump_pressures?.secondary_rows || []);
      const coolingTankRows = computed(() => {
        const tanks = documentRef.value?.cooling_pump_pressures?.tanks || {};
        return ["west", "east"].map((zone) => {
          const row = tanks?.[zone] && typeof tanks[zone] === "object" ? tanks[zone] : {};
          return {
            zone,
            zone_label: String(row.zone_label || (zone === "east" ? "东区" : "西区")).trim(),
            temperature: String(row.temperature ?? ""),
            level: String(row.level ?? ""),
          };
        });
      });
      const {
        selectedSessionId,
        latestSessionId,
        isHistoryMode,
        historySessions,
        selectedSessionInHistoryList,
        selectedSessionIdInListOrEmpty,
        historySelectorHint,
        sessionSummary,
        currentDutyDateText,
        currentDutyShiftText,
        currentModeText,
        refreshActionBase,
        saveActionBase,
        downloadActionBase,
        capacityDownloadActionBase,
        capacityImageSendActionBase,
        regenerateActionBase,
        confirmActionBase,
        retryCloudSyncActionBase,
        updateHistoryCloudSyncActionBase,
        returnToLatestActionBase,
        showRefreshAction,
        showSaveAction,
        showDownloadAction,
        showCapacityDownloadAction,
        showCapacityImageSendAction,
        showRegenerateAction,
        showConfirmAction,
        showReturnToLatestAction,
        reviewSaveBadge,
        reviewCloudSheetVm,
        reviewCloudSheetUrl,
        reviewHeaderBadges,
        refreshActionVm,
        downloadActionVm,
        capacityDownloadActionVm,
        capacityImageSendActionVm,
        regenerateActionVm,
        capacityDownloadDisabled,
        reviewStatusBanners,
        confirmActionVm,
        saveActionVm,
        retryCloudSyncActionVm,
        showRetryCloudSyncAction,
        updateHistoryCloudSyncActionVm,
        showUpdateHistoryCloudSyncAction,
        returnToLatestActionVm,
      } = createHandoverReviewDisplayUiHelpers({
        computed,
        session,
        reviewContext,
        reviewDisplayState,
        historyState,
        historyLoading,
        activeRouteSelection,
        loading,
        saving,
        downloading,
        capacityDownloading,
        capacityImageSending,
        regenerating,
        attachmentDelivery,
        attachmentGenerationId,
        preparingDelivery,
        confirming,
        retryingCloudSync,
        updatingHistoryCloudSync,
        dirty,
        syncingRemoteRevision,
        needsRefresh,
        staleRevisionConflict,
        cloudSyncBusy,
        errorText,
        statusText,
        badgeVm,
        badgeVmFromDisplayItem,
        normalizeDisplayBadge,
        buildReviewActionVmBase,
        emptyReviewCloudSheetVm,
        resolveReviewActionDisabledReasonStrict,
        shiftTextFromCode,
      });
      // Delivery gate for this building alone; the five-building upload gate is not part of it.
      const attachmentDeliveryGate = computed(() => resolveAttachmentDeliveryGate(attachmentDelivery.value, {
        expectedGenerationId: attachmentGenerationId.value,
      }));
      const attachmentDeliveryUi = computed(() => resolveAttachmentDeliveryUi(attachmentDelivery.value, {
        expectedGenerationId: attachmentGenerationId.value,
      }));
      const attachmentDeliveryBadges = computed(() => {
        const { gate } = attachmentDeliveryUi.value;
        const badges = [
          badgeVm(
            attachmentDeliveryUi.value.text,
            attachmentDeliveryUi.value.tone,
            "soft",
            gate.delivery.status === "uploaded" ? "check" : "dot",
          ),
        ];
        if (gate.delivery.record_url) {
          badges.push({
            ...badgeVm("多维记录", "info", "soft", "link"),
            href: gate.delivery.record_url,
          });
        }
        return badges;
      });
      const attachmentDeliveryBusy = computed(() => {
        const gate = attachmentDeliveryGate.value;
        return gate.is_busy || (preparingDelivery.value && !(gate.is_ready && gate.delivery.status === "uploaded"));
      });
      const showAttachmentDeliveryRetry = computed(() => attachmentDeliveryGate.value.show_retry);
      const attachmentDeliveryRecordUrl = computed(() => attachmentDeliveryGate.value.delivery.record_url || "");
      const attachmentDeliveryErrorText = computed(() => {
        const { gate } = attachmentDeliveryUi.value;
        if (gate.delivery.status === "failed" || gate.is_stale) return gate.reason || gate.delivery.error || "";
        if (gate.delivery.upload_error) return `成品可下载，班次附件上传失败：${gate.delivery.upload_error}`;
        return "";
      });
      const reviewPendingTitle = computed(() => sessionSummary.value || "当前班次");
      const reviewPendingMessage = computed(() => {
        const backendMessage = String(reviewContext.value?.message || "").trim();
        if (backendMessage) return backendMessage;
        if (errorText.value) return errorText.value;
        const dateText = String(reviewContext.value?.duty_date || activeRouteSelection.value.dutyDate || "").trim();
        const shiftText = shiftTextFromCode(reviewContext.value?.duty_shift || activeRouteSelection.value.dutyShift || "");
        const prefix = dateText ? `${dateText} ${shiftText}` : "当前班次";
        return `${prefix}交接班数据尚未生成，请在数据生成后再来查看。`;
      });
      function fixedFieldValue(cellName) {
        const target = String(cellName || "").trim().toUpperCase();
        const blocks = Array.isArray(documentRef.value?.fixed_blocks) ? documentRef.value.fixed_blocks : [];
        for (const block of blocks) {
          const fields = Array.isArray(block?.fields) ? block.fields : [];
          for (const field of fields) {
            if (String(field?.cell || "").trim().toUpperCase() === target) {
              return String(field?.value ?? "").trim();
            }
          }
        }
        return "";
      }

      function personOption(name, source = "") {
        const text = String(name || "").trim();
        if (!text) return null;
        return {
          name: text,
          key: normalizePersonName(text),
          source: String(source || "").trim(),
          label: source ? `${text} · ${source}` : text,
        };
      }

      function dedupePersonOptions(options) {
        const seen = new Set();
        return (Array.isArray(options) ? options : [])
          .filter(Boolean)
          .filter((item) => {
            const key = normalizePersonName(item.name);
            if (!key || seen.has(key)) return false;
            seen.add(key);
            return true;
          });
      }

      const currentDutyPersonOptions = computed(() => splitPersonNames(fixedFieldValue("C3")).map((name) => personOption(name, "值班人")));
      const handoverPersonOptions = computed(() => splitPersonNames(fixedFieldValue("G3")).map((name) => personOption(name, "接班人")));
      const dutyPersonOptions = computed(() => dedupePersonOptions([
        ...currentDutyPersonOptions.value,
        ...handoverPersonOptions.value,
      ]));
      const engineerPersonOptions = computed(() => {
        const rows = Array.isArray(engineerDirectoryRows.value) ? engineerDirectoryRows.value : [];
        const currentBuilding = String(building.value || "").trim();
        const sameBuilding = rows.filter((row) => String(row?.building || "").trim() === currentBuilding);
        const sourceRows = sameBuilding.length ? sameBuilding : rows;
        return dedupePersonOptions(sourceRows.map((row) => {
          const name = String(row?.supervisor || "").trim();
          const specialty = String(row?.specialty || row?.position || "工程师").trim();
          return personOption(name, specialty || "工程师");
        }));
      });
      const sectionPersonOptions = computed(() => dedupePersonOptions([
        ...dutyPersonOptions.value,
        ...engineerPersonOptions.value,
      ]));

      async function ensureEngineerDirectoryLoaded() {
        if (engineerDirectoryLoaded.value || engineerDirectoryLoading.value) return;
        engineerDirectoryLoading.value = true;
        engineerDirectoryError.value = "";
        try {
          const response = await getHandoverEngineerDirectoryApi();
          engineerDirectoryRows.value = Array.isArray(response?.rows) ? response.rows : [];
          engineerDirectoryLoaded.value = true;
        } catch (error) {
          engineerDirectoryError.value = String(error?.message || error || "工程师目录读取失败");
          engineerDirectoryRows.value = [];
        } finally {
          engineerDirectoryLoading.value = false;
        }
      }

      function isEventRefreshSection(section) {
        const name = normalizeHeaderLabel(section?.name);
        return ["新事件处理", "历史事件跟进", "维护管理", "变更管理", "培训管理"]
          .some((target) => name.includes(target));
      }

      function isSectionPersonColumn(section, column) {
        const label = normalizeHeaderLabel(column?.label || column?.key);
        if (!label || label.includes("执行方")) return false;
        return label.includes("跟进人") || label.includes("执行人") || label.includes("随工人");
      }

      function findSectionPersonColumn(section) {
        const columns = Array.isArray(section?.columns) ? section.columns : [];
        return columns.find((column) => isSectionPersonColumn(section, column)) || null;
      }

      function selectedSectionPersonValues(sectionIndex) {
        const values = selectedSectionPeople.value?.[sectionIndex];
        return Array.isArray(values) ? values : [];
      }

      function updateSectionPersonSelection(sectionIndex, event) {
        const selected = Array.from(event?.target?.selectedOptions || [])
          .map((option) => String(option.value || "").trim())
          .filter(Boolean);
        selectedSectionPeople.value = {
          ...selectedSectionPeople.value,
          [sectionIndex]: selected,
        };
      }

      async function fillSectionPeople(sectionIndex) {
        const section = documentRef.value.sections?.[sectionIndex];
        const column = findSectionPersonColumn(section);
        const selected = selectedSectionPersonValues(sectionIndex);
        if (!section || !column || !selected.length) {
          statusText.value = "请选择要填入的人名";
          return;
        }
        const locked = await ensureEditingLock();
        if (!locked) {
          statusText.value = "当前审核页正在其他终端编辑，请等待或刷新后重试";
          return;
        }
        const rows = Array.isArray(section.rows) ? section.rows : [];
        const value = joinPersonNames(selected);
        let changed = 0;
        for (const row of rows) {
          if (!row || !row.cells || !hasSectionRowContent(row, section.columns)) continue;
          if (String(row.cells[column.key] ?? "") === value) continue;
          row.cells[column.key] = value;
          row.is_placeholder_row = !hasSectionRowContent(row, section.columns);
          changed += 1;
        }
        if (!changed) {
          statusText.value = "当前分类没有可填入的人名行";
          return;
        }
        markDocumentDirty({ region: "sections" });
        statusText.value = `已将${value}填入${section.name}，待保存`;
      }

      function toggleSectionPerson(sectionIndex, rowIndex, columnKey, personName) {
        const section = documentRef.value.sections?.[sectionIndex];
        const row = section?.rows?.[rowIndex];
        if (!section || !row || !row.cells) return;
        const nextValue = togglePersonNameValue(row.cells[columnKey], personName);
        updateSectionCell(sectionIndex, rowIndex, columnKey, nextValue);
      }

      function sectionPersonActive(row, columnKey, personName) {
        return hasPersonNameValue(row?.cells?.[columnKey], personName);
      }

      function isFooterHandoverPersonColumn(column) {
        const key = String(column?.key || "").trim().toUpperCase();
        const label = normalizeHeaderLabel(column?.label || "");
        return key === "H" || label.includes("清点确认人") || label.includes("接班");
      }

      function toggleFooterHandoverPerson(blockIndex, rowIndex, columnKey, personName) {
        const block = documentRef.value.footer_blocks?.[blockIndex];
        const row = block?.rows?.[rowIndex];
        if (!block || block.type !== "inventory_table" || !row || !row.cells) return;
        const nextValue = togglePersonNameValue(row.cells[columnKey], personName, { max: 2 });
        updateFooterCell(blockIndex, rowIndex, columnKey, nextValue);
      }

      function footerPersonActive(row, columnKey, personName) {
        return hasPersonNameValue(row?.cells?.[columnKey], personName);
      }

      function normalizeEventSectionRows(section, rows) {
        const columns = resolveSectionColumns(section);
        const normalizedRows = (Array.isArray(rows) ? rows : []).map((row) => normalizeSectionRow(row, columns));
        const contentRows = normalizedRows.filter((row) => hasSectionRowContent(row, columns));
        return contentRows.length ? contentRows : [blankRow(columns)];
      }

      function applyEventSectionRows(sectionName, rows) {
        const sections = Array.isArray(documentRef.value.sections) ? documentRef.value.sections : [];
        const targetName = String(sectionName || "").trim();
        const sectionIndex = sections.findIndex((section) => String(section?.name || "").trim() === targetName);
        if (sectionIndex < 0) return false;
        const section = sections[sectionIndex];
        section.rows = normalizeEventSectionRows(section, rows);
        return true;
      }

      async function refreshEventSectionFromBitable(sectionName) {
        const targetName = String(sectionName || "").trim();
        if (!session.value?.session_id || !targetName) return;
        if (targetName === "培训管理") return refreshTrainingSection();
        if (dirtyRegions.value.sections && typeof window !== "undefined") {
          const confirmed = window.confirm("刷新会覆盖该分类当前未保存内容，是否继续？");
          if (!confirmed) return;
        }
        const locked = await ensureEditingLock();
        if (!locked) {
          statusText.value = "当前审核页正在其他终端编辑，请等待或刷新后重试";
          return;
        }
        eventSectionsRefreshing.value = true;
        errorText.value = "";
        statusText.value = `正在刷新${targetName}...`;
        try {
          const response = await refreshHandoverReviewEventSectionsApi(buildingCode, {
            session_id: session.value.session_id,
            client_id: reviewClientId,
            section_name: targetName,
          });
          const sections = response?.sections && typeof response.sections === "object" ? response.sections : {};
          const updated = applyEventSectionRows(targetName, sections[targetName]);
          if (!updated) {
            throw new Error(`未找到${targetName}分类`);
          }
          markDocumentDirty({ region: "sections" });
          statusText.value = `${targetName}已从多维刷新，正在保存...`;
          const saved = await saveDocument({ reason: "event_section_refresh", allowSubstationFailure: true });
          statusText.value = saved
            ? `${targetName}已从多维刷新并保存`
            : `${targetName}已刷新，但保存未完成，请处理提示后手动保存`;
        } catch (error) {
          errorText.value = String(error?.message || error || "刷新分类数据失败");
          statusText.value = "刷新分类数据失败";
        } finally {
          eventSectionsRefreshing.value = false;
        }
      }

      async function refreshTrainingSection() {
        if (eventSectionsRefreshing.value || saving.value || loading.value) return;
        const sessionId = session.value?.session_id;
        eventSectionsRefreshing.value = true;
        errorText.value = "";
        try {
          if (dirty.value && !await saveDocument({ reason: "training_refresh", allowSubstationFailure: true })) return;
          if (!await ensureEditingLock()) throw new Error("当前审核页正在其他终端编辑，请稍后刷新");
          const response = await refreshHandoverReviewEventSectionsApi(buildingCode, {
            session_id: sessionId, client_id: reviewClientId, section_name: "培训管理",
          });
          if (session.value?.session_id !== sessionId || response.session_id !== sessionId) return;
          const section = documentRef.value.sections.find((item) => item.name === "培训管理");
          if (!section) throw new Error("当前模板未找到培训管理分类");
          const existing = section.rows.filter((row) => String(row.row_id || "").startsWith("training:")
            || !row.is_placeholder_row || hasSectionRowContent(row, section.columns));
          const merged = appendTrainingRows(existing, response.sections?.["培训管理"]);
          const added = merged.length - existing.length;
          if (added) {
            section.rows = merged.map((row) => normalizeSectionRow(row, resolveSectionColumns(section)));
            markDocumentDirty({ region: "sections" });
            if (!await saveDocument({ reason: "training_refresh", allowSubstationFailure: true })) return;
          }
          statusText.value = `培训已刷新，新增 ${added} 条，原有内容已保留`;
        } catch (error) {
          errorText.value = String(error?.message || error || "刷新培训失败，已保留原有内容");
        } finally {
          eventSectionsRefreshing.value = false;
        }
      }

      function clearSaveTimers() {
        // 审核页已改为显式保存，这里保留空实现，兼容现有调用点。
      }

      function clearHeartbeatTimer() {
        if (heartbeatTimer.value) {
          window.clearInterval(heartbeatTimer.value);
          heartbeatTimer.value = null;
        }
      }

      function applyConcurrencyState(raw, fallbackRevision = 0, sessionId = "") {
        const normalized = normalizeConcurrencyPayload(raw, fallbackRevision);
        const resolvedSessionId = String(sessionId || session.value?.session_id || "").trim();
        concurrency.value = normalized;
        if (normalized.client_holds_lock && resolvedSessionId) {
          heldLockSessionId.value = resolvedSessionId;
          restartHeartbeat();
          return;
        }
        heldLockSessionId.value = "";
        clearHeartbeatTimer();
      }

      function buildLockPayload(sessionId = "") {
        return {
          session_id: String(sessionId || session.value?.session_id || "").trim(),
          client_id: reviewClientId,
          holder_label: reviewHolderLabel,
        };
      }

      async function ensureEditingLock() {
        const sessionId = String(session.value?.session_id || "").trim();
        if (!buildingCode || !sessionId || !reviewClientId) return false;
        if (concurrency.value?.client_holds_lock && heldLockSessionId.value === sessionId) {
          restartHeartbeat();
          return true;
        }
        try {
          const response = await claimHandoverReviewLockApi(buildingCode, buildLockPayload(sessionId));
          applyConcurrencyState(response?.concurrency, currentDocumentRevision(), sessionId);
          return Boolean(concurrency.value?.client_holds_lock);
        } catch (_error) {
          return false;
        }
      }

      async function sendLockHeartbeat() {
        const sessionId = String(heldLockSessionId.value || session.value?.session_id || "").trim();
        if (!buildingCode || !sessionId || !reviewClientId) return;
        try {
          const response = await heartbeatHandoverReviewLockApi(buildingCode, {
            session_id: sessionId,
            client_id: reviewClientId,
          });
          applyConcurrencyState(response?.concurrency, currentDocumentRevision(), sessionId);
        } catch (_error) {
          clearHeartbeatTimer();
        }
      }

      function restartHeartbeat() {
        clearHeartbeatTimer();
        const sessionId = String(heldLockSessionId.value || "").trim();
        if (!sessionId || !concurrency.value?.client_holds_lock) return;
        heartbeatTimer.value = window.setInterval(() => {
          void sendLockHeartbeat();
        }, REVIEW_LOCK_HEARTBEAT_MS);
      }

      async function releaseCurrentLock({ keepalive = false } = {}) {
        const sessionId = String(heldLockSessionId.value || session.value?.session_id || "").trim();
        clearHeartbeatTimer();
        heldLockSessionId.value = "";
        if (!buildingCode || !sessionId || !reviewClientId) {
          applyConcurrencyState(null, currentDocumentRevision(), "");
          return;
        }
        const body = JSON.stringify({
          session_id: sessionId,
          client_id: reviewClientId,
        });
        if (keepalive && typeof window !== "undefined" && typeof window.fetch === "function") {
          try {
            void window.fetch(`/api/handover/review/${encodeURIComponent(buildingCode)}/lock/release`, {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body,
              keepalive: true,
            }).catch(() => {});
          } catch (_error) {
            // Ignore best-effort release failures during unload.
          }
          applyConcurrencyState(null, currentDocumentRevision(), "");
          return;
        }
        try {
          const response = await releaseHandoverReviewLockApi(buildingCode, {
            session_id: sessionId,
            client_id: reviewClientId,
          });
          applyConcurrencyState(response?.concurrency, currentDocumentRevision(), "");
        } catch (_error) {
          applyConcurrencyState(null, currentDocumentRevision(), "");
        }
      }

      function markRevisionConflict(message = "") {
        beginRemoteSaveRefresh(message || "其他用户正在保存，请稍等，系统将自动刷新最新内容。");
      }

      function isRevisionConflictError(error) {
        if (Number.parseInt(String(error?.httpStatus || 0), 10) !== 409) return false;
        const text = String(
          error?.message
          || error?.responseText
          || error?.responseRawText
          || "",
        ).trim().toLowerCase();
        if (!text) return false;
        return text.includes("revision conflict")
          || text.includes("revision落后")
          || text.includes("无法同步excel")
          || text.includes("版本冲突")
          || text.includes("已被其他人修改")
          || text.includes("内容已被其他")
          || text.includes("审核内容已被更新")
          || text.includes("已被其他楼栋更新");
      }

      function beginRemoteSaveRefresh(message = "其他用户正在保存，请稍等，系统将自动刷新最新内容。") {
        syncingRemoteRevision.value = true;
        staleRevisionConflict.value = false;
        needsRefresh.value = false;
        clearSaveTimers();
        errorText.value = "";
        statusText.value = message;
      }

      function touchEditingIntent() {
        if (!session.value) return;
        void ensureEditingLock();
      }

      function handleWindowBeforeUnload(event) {
        if (dirty.value || saving.value) {
          if (event && typeof event.preventDefault === "function") {
            event.preventDefault();
          }
          if (event) {
            event.returnValue = "";
          }
          return "";
        }
        void releaseCurrentLock({ keepalive: true });
        void releaseSubstation110kvLock({ keepalive: true });
        return undefined;
      }

      function handleReviewStatusBroadcast(event) {
        if (!event || event.key !== HANDOVER_REVIEW_STATUS_BROADCAST_KEY) return;
        if (saving.value || loading.value || syncingRemoteRevision.value) return;
        let payload = {};
        try {
          payload = JSON.parse(String(event.newValue || "{}"));
        } catch (_error) {
          return;
        }
        const incomingBatchKey = String(payload?.batch_key || "").trim();
        const currentBatchKey = String(session.value?.batch_key || batchStatus.value?.batch_key || "").trim();
        if (incomingBatchKey && currentBatchKey && incomingBatchKey !== currentBatchKey) return;
        void loadReviewData({ background: true });
      }

      function buildLoadParams() {
        const params = {
          client_id: reviewClientId,
        };
        if (activeRouteSelection.value.sessionId) {
          params.session_id = activeRouteSelection.value.sessionId;
          return params;
        }
        if (activeRouteSelection.value.dutyDate && activeRouteSelection.value.dutyShift) {
          params.duty_date = activeRouteSelection.value.dutyDate;
          params.duty_shift = activeRouteSelection.value.dutyShift;
        }
        return params;
      }

      function revisionNumber(value) {
        return Number.parseInt(String(value ?? 0), 10) || 0;
      }

      function resolveDocumentRevision(payload = {}, nextSession = null) {
        const hasDocumentPayload = Object.prototype.hasOwnProperty.call(payload || {}, "document");
        const candidates = [
          payload?.document_revision,
          payload?.snapshot_revision,
          payload?.session?.document_revision,
          nextSession?.document_revision,
        ];
        if (hasDocumentPayload) {
          candidates.push(nextSession?.revision);
        }
        for (const candidate of candidates) {
          const resolved = revisionNumber(candidate);
          if (resolved > 0) return resolved;
        }
        return 0;
      }

      function updateDocumentRevisionFromPayload(payload = {}, nextSession = null) {
        const resolved = resolveDocumentRevision(payload, nextSession);
        if (resolved > 0) {
          documentRevision.value = resolved;
        }
        return documentRevision.value;
      }

      function currentDocumentRevision() {
        return documentRevision.value
          || revisionNumber(session.value?.document_revision)
          || revisionNumber(session.value?.revision);
      }

      function buildStatusParams() {
        const params = buildLoadParams();
        const currentSessionId = String(session.value?.session_id || "").trim();
        const currentRevision = currentDocumentRevision();
        if (currentSessionId) {
          params.client_session_id = currentSessionId;
        }
        if (currentRevision > 0) {
          params.client_revision = currentRevision;
        }
        return params;
      }

      function shouldPreferBootstrapLoad({ forceLatest = false } = {}) {
        return true;
      }

      const selectedDutyDate = computed(() => activeRouteSelection.value.dutyDate || session.value?.duty_date || reviewContext.value?.duty_date || "");
      const selectedDutyShift = computed(() => activeRouteSelection.value.dutyShift || session.value?.duty_shift || reviewContext.value?.duty_shift || "day");
      const selectionBusy = computed(() => loading.value || saving.value || regenerating.value || confirming.value || cloudSyncBusy.value || eventSectionsRefreshing.value);
      async function selectDutyContext(dutyDate, dutyShift) {
        if (selectionBusy.value || !dutyDate || !["day", "night"].includes(dutyShift)) return;
        await switchToSession("", { dutyDate, dutyShift });
      }

      function syncRouteToCurrentSelection(nextHistory = historyState.value) {
        const selectedId = String(nextHistory?.selected_session_id || session.value?.session_id || "").trim();
        if (!selectedId && activeRouteSelection.value?.dutyDate && activeRouteSelection.value?.dutyShift) {
          syncReviewSelectionToUrl({
            dutyDate: activeRouteSelection.value.dutyDate,
            dutyShift: activeRouteSelection.value.dutyShift,
          });
          return;
        }
        syncReviewSelectionToUrl({
          sessionId: selectedId,
          isLatest: Boolean(nextHistory?.selected_is_latest),
        });
      }

      function buildHistoryCacheKey(sessionPayload = session.value, historyPayload = historyState.value) {
        const currentSessionId = String(sessionPayload?.session_id || "").trim();
        const latestId = String(historyPayload?.latest_session_id || currentSessionId || "").trim();
        const contextDate = String(reviewContext.value?.duty_date || activeRouteSelection.value?.dutyDate || "").trim();
        const contextShift = String(reviewContext.value?.duty_shift || activeRouteSelection.value?.dutyShift || "").trim();
        return `${buildingCode || ""}|${latestId}|${currentSessionId}|${contextDate}|${contextShift}`;
      }

      function applyAttachmentDelivery(payload) {
        if (!Object.prototype.hasOwnProperty.call(payload, "attachment_delivery")) return;
        const incoming = normalizeAttachmentDelivery(payload.attachment_delivery);
        if (!preparingDelivery.value) attachmentGenerationId.value = incoming.generation_id;
        attachmentDelivery.value = incoming;
      }

      function applyPayloadMeta(payload = {}) {
        const requestedSelection = { ...activeRouteSelection.value };
        const hasSessionPayload = Object.prototype.hasOwnProperty.call(payload || {}, "session");
        const nextSession = payload?.session && typeof payload.session === "object" ? cloneDeep(payload.session) : null;
        const nextDocumentRevision = updateDocumentRevisionFromPayload(payload, nextSession);
        if (hasSessionPayload) {
          session.value = nextSession;
          if (!nextSession) {
            documentRevision.value = 0;
          }
        }
        if (payload?.review_context && typeof payload.review_context === "object") {
          reviewContext.value = normalizeReviewContext(payload.review_context, activeRouteSelection.value);
        } else if (nextSession) {
          reviewContext.value = normalizeReviewContext({
            status: "ready",
            ready: true,
            duty_date: nextSession.duty_date,
            duty_shift: nextSession.duty_shift,
            batch_key: nextSession.batch_key,
          }, activeRouteSelection.value);
        }
        applySharedBlockPayload(payload || {});
        reviewDisplayState.value = normalizeReviewDisplayState(payload?.display_state || reviewDisplayState.value);
        applyAttachmentDelivery(payload);
        batchStatus.value = payload?.batch_status && typeof payload.batch_status === "object"
          ? cloneDeep(payload.batch_status)
          : batchStatus.value;
        const hasHistoryPayload = Object.prototype.hasOwnProperty.call(payload || {}, "history");
        if (hasHistoryPayload) {
          applyHistoryPayload(payload);
        } else {
          const currentHistory = historyState.value && typeof historyState.value === "object"
            ? cloneDeep(historyState.value)
            : {};
          const selectedId = String(hasSessionPayload ? (nextSession?.session_id || "") : (currentHistory.selected_session_id || session.value?.session_id || "")).trim();
          const latestId = String(
            payload?.latest_session_id
            || currentHistory.latest_session_id
            || nextSession?.session_id
            || "",
          ).trim();
          historyState.value = normalizeHistoryPayload(
            {
              ...currentHistory,
              latest_session_id: latestId,
              selected_session_id: selectedId,
              selected_is_latest: selectedId
                ? Boolean(latestId && selectedId === latestId)
                : (!activeRouteSelection.value.sessionId
                  && !(activeRouteSelection.value.dutyDate && activeRouteSelection.value.dutyShift)),
              sessions: Array.isArray(currentHistory.sessions) ? currentHistory.sessions : [],
            },
            nextSession || session.value,
          );
          if (!historyLoaded.value) {
            historyCacheKey.value = "";
          }
        }
        const selectedId = String(historyState.value?.selected_session_id || nextSession?.session_id || session.value?.session_id || "").trim();
        if (requestedSelection.sessionId || (requestedSelection.dutyDate && requestedSelection.dutyShift)) {
          activeRouteSelection.value = requestedSelection;
          syncReviewSelectionToUrl(requestedSelection);
        } else if (!selectedId && reviewContext.value?.duty_date && reviewContext.value?.duty_shift) {
          const routeHadExplicitDuty = Boolean(activeRouteSelection.value.dutyDate && activeRouteSelection.value.dutyShift);
          activeRouteSelection.value = {
            sessionId: "",
            dutyDate: routeHadExplicitDuty ? reviewContext.value.duty_date : "",
            dutyShift: routeHadExplicitDuty ? reviewContext.value.duty_shift : "",
          };
          syncReviewSelectionToUrl(routeHadExplicitDuty
            ? { dutyDate: reviewContext.value.duty_date, dutyShift: reviewContext.value.duty_shift }
            : {});
        } else {
          activeRouteSelection.value = {
            sessionId: historyState.value?.selected_is_latest ? "" : selectedId,
            dutyDate: "",
            dutyShift: "",
          };
          syncRouteToCurrentSelection(historyState.value);
        }
        applyConcurrencyState(
          payload?.concurrency,
          nextDocumentRevision || nextSession?.document_revision || nextSession?.revision || session.value?.document_revision || session.value?.revision || 0,
          nextSession?.session_id || session.value?.session_id || "",
        );
      }

      function clearMetaControllers() {
        activeMetaControllers.forEach((controller) => {
          if (controller && typeof controller.abort === "function") {
            controller.abort();
          }
        });
        activeMetaControllers = [];
      }

      function createRequestController() {
        return typeof AbortController === "function" ? new AbortController() : null;
      }

      function isRequestAbort(error) {
        const text = String(error?.message || error || "").trim().toLowerCase();
        return error?.name === "AbortError" || text.includes("signal is aborted");
      }

      function buildRequestOptions(controller = null) {
        if (!controller) {
          return {};
        }
        return {
          signal: controller.signal,
          retryTransientNetworkErrors: false,
        };
      }

      function resolvePollInterval(reviewUi = {}) {
        return Math.max(
          MIN_POLL_INTERVAL_MS,
          Number(reviewUi.poll_interval_sec || DEFAULT_POLL_INTERVAL_MS / 1000) * 1000,
        );
      }

      function applyHistoryPayload(payload = {}) {
        const normalizedHistory = normalizeHistoryPayload(payload?.history || {}, session.value);
        historyState.value = normalizedHistory;
        historyLoaded.value = true;
        historyCacheKey.value = buildHistoryCacheKey(session.value, normalizedHistory);
        // A history list is metadata, not a navigation response.
      }

      async function ensureHistoryLoaded({ force = false } = {}) {
        if (!buildingCode) {
          return;
        }
        const targetKey = buildHistoryCacheKey();
        if (!force && historyLoaded.value && historyCacheKey.value === targetKey) {
          return;
        }
        if (historyLoading.value) {
          return;
        }
        const shouldForce = Boolean(force || !historyLoaded.value);
        historyLoading.value = true;
        const requestSeq = latestLoadRequestSeq;
        try {
          const params = buildLoadParams();
          const selectedDate = activeRouteSelection.value.dutyDate || session.value?.duty_date;
          if (selectedDate) params.history_date = selectedDate;
          if (shouldForce) {
            params.force = Date.now();
          }
          const payload = await getHandoverReviewHistoryApi(
            buildingCode,
            params,
          );
          if (requestSeq === latestLoadRequestSeq) applyHistoryPayload(payload || {});
        } catch (error) {
          if (!errorText.value) {
            statusText.value = String(error?.message || error || "历史交接班日志加载失败");
          }
        } finally {
          historyLoading.value = false;
        }
      }

      function applySharedBlockPayload(payload = {}) {
        const shared = payload?.shared_blocks && typeof payload.shared_blocks === "object" ? payload.shared_blocks : {};
        const locks = payload?.shared_block_locks && typeof payload.shared_block_locks === "object" ? payload.shared_block_locks : {};
        if (Object.prototype.hasOwnProperty.call(shared, "outdoor_temperature")) {
          const incomingOutdoor = normalizeOutdoorTemperatureBlock(shared.outdoor_temperature || {});
          const currentOutdoorRevision = Number(sharedBlocks.value?.outdoor_temperature?.revision || 0);
          const incomingOutdoorRevision = Number(incomingOutdoor.revision || 0);
          if (!currentOutdoorRevision || !incomingOutdoorRevision || incomingOutdoorRevision >= currentOutdoorRevision) {
            sharedBlocks.value = {
              ...sharedBlocks.value,
              outdoor_temperature: incomingOutdoor,
            };
            if (!dirtyRegions.value.fixed_blocks && !saving.value && !documentHydrating.value) {
              applyOutdoorTemperatureCellsToDocument(documentRef.value, incomingOutdoor.cells);
            }
          }
          sharedBlockLocks.value = {
            ...sharedBlockLocks.value,
            outdoor_temperature: normalizeSharedLockPayload(
              locks.outdoor_temperature || sharedBlockLocks.value.outdoor_temperature,
              incomingOutdoor.revision,
            ),
          };
        }
        const hasIncomingSubstation = Object.prototype.hasOwnProperty.call(shared, "substation_110kv");
        const selectedBatchKey = String(payload?.session?.batch_key || payload?.review_context?.batch_key || session.value?.batch_key || "").trim();
        const previousBlock = normalizeSubstation110kvBlock(sharedBlocks.value.substation_110kv);
        const batchChanged = Boolean(selectedBatchKey && selectedBatchKey !== previousBlock.batch_key);
        const currentBlock = batchChanged ? normalizeSubstation110kvBlock({ batch_key: selectedBatchKey }) : previousBlock;
        const incomingBlock = hasIncomingSubstation ? normalizeSubstation110kvBlock(shared.substation_110kv) : currentBlock;
        if (selectedBatchKey && incomingBlock.batch_key && incomingBlock.batch_key !== selectedBatchKey) return;
        if (batchChanged && substation110kvDirty.value) return;
        if (hasIncomingSubstation && incomingBlock.revision < currentBlock.revision) return;
        const previousSubstationLock = normalizeSharedLockPayload(
          batchChanged ? {} : sharedBlockLocks.value.substation_110kv,
          currentBlock.revision,
        );
        const incomingLock = normalizeSharedLockPayload(locks.substation_110kv || previousSubstationLock, incomingBlock.revision);
        if (batchChanged) {
          clearSubstation110kvAutoSaveTimer();
          clearSubstation110kvPreviewSyncTimer();
          substation110kvDirtyMarked.value = false;
        }
        const serverRevisionChanged = hasIncomingSubstation && incomingBlock.revision !== currentBlock.revision;
        const preserveLocalRows = Boolean(substation110kvDirty.value) && !serverRevisionChanged;
        const localEditingInterrupted = serverRevisionChanged && (Boolean(substation110kvDirty.value) || Boolean(previousSubstationLock?.client_holds_lock));
        if (preserveLocalRows && hasIncomingSubstation) {
          sharedBlocks.value = {
            ...sharedBlocks.value,
            substation_110kv: {
              ...incomingBlock,
              rows: currentBlock.rows,
            },
          };
        } else if (!substation110kvDirty.value || serverRevisionChanged) {
          sharedBlocks.value = {
            ...sharedBlocks.value,
            substation_110kv: incomingBlock,
          };
          if (localEditingInterrupted) {
            stopSubstation110kvLocalEditing("110站已将数据修改，当前编辑已停止，请基于最新内容继续。");
          } else if (serverRevisionChanged && !dirty.value && !saving.value) {
            statusText.value = "110KV变电站已同步最新内容";
          }
        }
        sharedBlockLocks.value = {
          ...sharedBlockLocks.value,
          substation_110kv: incomingLock,
        };
        if (sharedBlockLocks.value.substation_110kv?.client_holds_lock) {
          restartSubstation110kvHeartbeat();
          scheduleSubstation110kvIdleRelease();
        } else {
          clearSubstation110kvHeartbeat();
          clearSubstation110kvIdleReleaseTimer();
        }
      }

      function buildSubstation110kvPayload() {
        return {
          session_id: String(session.value?.session_id || "").trim(),
          client_id: reviewClientId,
          holder_label: reviewHolderLabel,
        };
      }

      function clearSubstation110kvAutoSaveTimer() {
        if (substation110kvAutoSaveTimer.value) {
          window.clearTimeout(substation110kvAutoSaveTimer.value);
          substation110kvAutoSaveTimer.value = null;
        }
      }

      function clearSubstation110kvPreviewSyncTimer() {
        if (substation110kvPreviewSyncTimer.value) {
          window.clearTimeout(substation110kvPreviewSyncTimer.value);
          substation110kvPreviewSyncTimer.value = null;
        }
      }

      function clearSubstation110kvIdleReleaseTimer() {
        if (substation110kvIdleReleaseTimer.value) {
          window.clearTimeout(substation110kvIdleReleaseTimer.value);
          substation110kvIdleReleaseTimer.value = null;
        }
      }

      function scheduleSubstation110kvIdleRelease() {
        clearSubstation110kvIdleReleaseTimer();
        if (!sharedBlockLocks.value.substation_110kv?.client_holds_lock) return;
        if (substation110kvDirty.value || substation110kvAutoSavePromise) return;
        substation110kvIdleReleaseTimer.value = window.setTimeout(() => {
          if (substation110kvDirty.value || substation110kvAutoSavePromise) return;
          void releaseSubstation110kvLock();
        }, SUBSTATION_110KV_LOCK_RELEASE_IDLE_MS);
      }

      async function flushSubstation110kvAutoSave() {
        clearSubstation110kvAutoSaveTimer();
        if (!buildingCode || !session.value || !reviewClientId) return true;
        if (!substation110kvDirty.value) return true;
        if (!sharedBlockLocks.value.substation_110kv?.client_holds_lock) {
          const locked = await ensureSubstation110kvLock();
          if (!locked) return false;
        }
        clearSubstation110kvPreviewSyncTimer();
        const marked = await markSubstation110kvServerDirty();
        if (!marked) return false;
        if (substation110kvAutoSavePromise) {
          try {
            await substation110kvAutoSavePromise;
          } catch (_error) {
            // The in-flight save path already surfaced the error state.
          }
          if (!substation110kvDirty.value) return true;
        }
        clearSubstation110kvAutoSaveTimer();
        const requestSeq = ++latestSubstation110kvSaveSeq;
        const saveVersion = substation110kvLocalVersion;
        const block = cloneDeep(substation110kvBlock.value);
        substation110kvAutoSavePromise = (async () => {
          try {
            const response = await saveHandoverReview110kvApi(buildingCode, {
              session_id: session.value.session_id,
              client_id: reviewClientId,
              base_revision: block.revision,
              rows: block.rows,
            });
            if (requestSeq !== latestSubstation110kvSaveSeq) return !substation110kvDirty.value;
            const savedBlock = normalizeSubstation110kvBlock(response?.shared_blocks?.substation_110kv || block);
            if (saveVersion === substation110kvLocalVersion) {
              applySharedBlockPayload(response || {});
              substation110kvDirty.value = false;
              substation110kvDirtyMarked.value = false;
              refreshDirtyFlagFromRegions();
              statusText.value = dirty.value ? "110KV变电站已自动保存" : "已保存";
              scheduleSubstation110kvIdleRelease();
            } else {
              const currentBlock = normalizeSubstation110kvBlock(sharedBlocks.value.substation_110kv || {});
              sharedBlocks.value = {
                ...sharedBlocks.value,
                substation_110kv: {
                  ...savedBlock,
                  rows: currentBlock.rows,
                },
              };
              sharedBlockLocks.value = {
                ...sharedBlockLocks.value,
                substation_110kv: normalizeSharedLockPayload(
                  response?.shared_block_locks?.substation_110kv || sharedBlockLocks.value.substation_110kv,
                  savedBlock.revision,
                ),
              };
              substation110kvDirtyMarked.value = false;
              scheduleSubstation110kvAutoSave();
            }
            broadcastHandoverReviewStatusChange(response || {});
            return saveVersion === substation110kvLocalVersion;
          } finally {
            if (requestSeq === latestSubstation110kvSaveSeq) {
              substation110kvAutoSavePromise = null;
            }
          }
        })();
        try {
          return await substation110kvAutoSavePromise;
        } catch (error) {
          if (isRevisionConflictError(error)) {
            const message = String(error?.message || "110KV变电站内容已被其他楼栋更新，请刷新后重试");
            if (message.includes("正在其他楼栋") || message.includes("正在其他")) {
              stopSubstation110kvLocalEditing(
                "110KV变电站正在其他楼栋编辑，本次110KV未保存，普通内容可继续保存。",
                { reloadLatest: true },
              );
              return false;
            }
            beginRemoteSaveRefresh(message);
            void loadReviewData({ background: true });
            return false;
          }
          errorText.value = String(error?.message || error || "110KV变电站自动保存失败");
          statusText.value = "110KV变电站自动保存失败，请处理后重试。";
          return false;
        } finally {
          substation110kvAutoSavePromise = null;
        }
      }

      function scheduleSubstation110kvAutoSave() {
        clearSubstation110kvAutoSaveTimer();
        if (!sharedBlockLocks.value.substation_110kv?.client_holds_lock) return;
        substation110kvAutoSaveTimer.value = window.setTimeout(() => {
          void flushSubstation110kvAutoSave();
        }, SUBSTATION_110KV_AUTO_SAVE_DEBOUNCE_MS);
      }

      async function flushSubstation110kvPreviewSync() {
        clearSubstation110kvPreviewSyncTimer();
        if (!buildingCode || !session.value || !reviewClientId || !substation110kvDirty.value) return true;
        const locked = await ensureSubstation110kvLock();
        if (!locked) {
          statusText.value = "110KV变电站锁定失败，请刷新后重试。";
          void loadReviewData({ background: true });
          return false;
        }
        const marked = await markSubstation110kvServerDirty(
          cloneDeep(substation110kvBlock.value),
          { force: true },
        );
        if (marked && substation110kvDirty.value) {
          scheduleSubstation110kvAutoSave();
        }
        return marked;
      }

      function scheduleSubstation110kvPreviewSync() {
        clearSubstation110kvPreviewSyncTimer();
        if (!substation110kvDirty.value) return;
        substation110kvPreviewSyncTimer.value = window.setTimeout(() => {
          void flushSubstation110kvPreviewSync();
        }, SUBSTATION_110KV_PREVIEW_SYNC_DEBOUNCE_MS);
      }

      function clearSubstation110kvHeartbeat() {
        if (substation110kvHeartbeatTimer.value) {
          window.clearInterval(substation110kvHeartbeatTimer.value);
          substation110kvHeartbeatTimer.value = null;
        }
      }

      async function sendSubstation110kvHeartbeat() {
        if (!buildingCode || !session.value || !reviewClientId) return;
        try {
          const response = await heartbeatHandoverReview110kvLockApi(buildingCode, {
            session_id: session.value.session_id,
            client_id: reviewClientId,
          });
          applySharedBlockPayload(response || {});
        } catch (_error) {
          clearSubstation110kvHeartbeat();
        }
      }

      function restartSubstation110kvHeartbeat() {
        clearSubstation110kvHeartbeat();
        if (!sharedBlockLocks.value.substation_110kv?.client_holds_lock) return;
        substation110kvHeartbeatTimer.value = window.setInterval(() => {
          void sendSubstation110kvHeartbeat();
        }, REVIEW_LOCK_HEARTBEAT_MS);
      }

      async function ensureSubstation110kvLock() {
        if (!buildingCode || !session.value || !reviewClientId) return false;
        if (sharedBlockLocks.value.substation_110kv?.client_holds_lock) {
          restartSubstation110kvHeartbeat();
          return true;
        }
        try {
          const response = await claimHandoverReview110kvLockApi(buildingCode, buildSubstation110kvPayload());
          applySharedBlockPayload(response || {});
          return Boolean(sharedBlockLocks.value.substation_110kv?.client_holds_lock);
        } catch (error) {
          errorText.value = String(error?.message || error || "110KV变电站锁定失败");
          return false;
        }
      }

      async function markSubstation110kvServerDirty(blockOverride = null, { force = false } = {}) {
        if (!buildingCode || !session.value || !reviewClientId) return false;
        if (!force && substation110kvDirtyMarked.value && sharedBlockLocks.value.substation_110kv?.dirty) {
          return true;
        }
        const block = normalizeSubstation110kvBlock(blockOverride || substation110kvBlock.value);
        const markRequest = async () => {
          const response = await markHandoverReview110kvDirtyApi(buildingCode, {
            session_id: session.value.session_id,
            client_id: reviewClientId,
            rows: block.rows,
          });
          applySharedBlockPayload(response || {});
          substation110kvDirtyMarked.value = true;
          return true;
        };
        try {
          const nextMarkPromise = substation110kvDirtyMarkPromise.catch(() => true).then(markRequest);
          substation110kvDirtyMarkPromise = nextMarkPromise.catch(() => true);
          return await nextMarkPromise;
        } catch (error) {
          errorText.value = String(error?.message || error || "110KV变电站dirty状态标记失败");
          statusText.value = "110KV变电站锁定或标记失败，请重试。";
          return false;
        }
      }

      async function releaseSubstation110kvLock({ keepalive = false } = {}) {
        clearSubstation110kvHeartbeat();
        clearSubstation110kvIdleReleaseTimer();
        clearSubstation110kvAutoSaveTimer();
        clearSubstation110kvPreviewSyncTimer();
        if (!buildingCode || !session.value || !reviewClientId) return;
        const body = JSON.stringify({
          session_id: session.value.session_id,
          client_id: reviewClientId,
        });
        if (keepalive && typeof window !== "undefined" && typeof window.fetch === "function") {
          try {
            void window.fetch(`/api/handover/review/${encodeURIComponent(buildingCode)}/shared-blocks/110kv/lock/release`, {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              body,
              keepalive: true,
            }).catch(() => {});
          } catch (_error) {
            // Ignore best-effort release failures during unload.
          }
          return;
        }
        try {
          const response = await releaseHandoverReview110kvLockApi(buildingCode, {
            session_id: session.value.session_id,
            client_id: reviewClientId,
          });
          applySharedBlockPayload(response || {});
        } catch (_error) {
          sharedBlockLocks.value = {
            ...sharedBlockLocks.value,
            substation_110kv: normalizeSharedLockPayload({}, sharedBlocks.value.substation_110kv?.revision || 0),
          };
        }
      }

      async function applyStatusPayload(payload = {}, { background = false } = {}) {
        applyAttachmentDelivery(payload);
        if (background && documentOmitted.value && !dirty.value && !errorText.value && payload?.session?.session_id) {
          await loadReviewData({ background: false, mode: "bootstrap" });
          return;
        }
        const reviewUi = payload?.review_ui && typeof payload.review_ui === "object" ? payload.review_ui : {};
        pollIntervalMs.value = resolvePollInterval(reviewUi);
        restartPollTimer();
        const nextDisplayState = normalizeReviewDisplayState(payload?.display_state || reviewDisplayState.value);
        applySharedBlockPayload(payload || {});
        reviewDisplayState.value = nextDisplayState;

        const hasSessionPayload = Object.prototype.hasOwnProperty.call(payload || {}, "session");
        const incomingSession = payload?.session && typeof payload.session === "object" ? cloneDeep(payload.session) : {};
        const currentSessionId = String(session.value?.session_id || "").trim();
        const incomingSessionId = String(incomingSession.session_id || "").trim();
        const incomingRevision = updateDocumentRevisionFromPayload(payload, incomingSession);
        const currentRevision = currentDocumentRevision();
        if (payload?.review_context && typeof payload.review_context === "object") {
          reviewContext.value = normalizeReviewContext(payload.review_context, activeRouteSelection.value);
        } else if (incomingSessionId) {
          reviewContext.value = normalizeReviewContext({
            status: "ready",
            ready: true,
            duty_date: incomingSession.duty_date,
            duty_shift: incomingSession.duty_shift,
            batch_key: incomingSession.batch_key,
          }, activeRouteSelection.value);
        }

        batchStatus.value = payload?.batch_status && typeof payload.batch_status === "object"
          ? cloneDeep(payload.batch_status)
          : batchStatus.value;
        const incomingLatestSessionId = String(payload?.latest_session_id || "").trim();
        if (incomingLatestSessionId) {
          const currentHistory = historyState.value && typeof historyState.value === "object"
            ? cloneDeep(historyState.value)
            : {};
          historyState.value = normalizeHistoryPayload(
            {
              ...currentHistory,
              latest_session_id: incomingLatestSessionId,
              selected_session_id: String(currentHistory.selected_session_id || incomingSession.session_id || session.value?.session_id || "").trim(),
              sessions: Array.isArray(currentHistory.sessions) ? currentHistory.sessions : [],
            },
            incomingSession && Object.keys(incomingSession).length ? incomingSession : session.value,
          );
        }
        applyConcurrencyState(payload?.concurrency, incomingRevision || currentRevision, incomingSessionId || currentSessionId);
        if (hasSessionPayload && !incomingSessionId) {
          session.value = null;
          documentRef.value = normalizeDocument({});
          documentRevision.value = 0;
          dirtyRegions.value = emptyDirtyRegions();
          outdoorTemperatureDirty.value = false;
          dirty.value = false;
          capacityLinkedDirty.value = false;
          staleRevisionConflict.value = false;
          if (reviewContext.value?.duty_date && reviewContext.value?.duty_shift) {
            const routeHadExplicitDuty = Boolean(activeRouteSelection.value.dutyDate && activeRouteSelection.value.dutyShift);
            activeRouteSelection.value = {
              sessionId: "",
              dutyDate: routeHadExplicitDuty ? reviewContext.value.duty_date : "",
              dutyShift: routeHadExplicitDuty ? reviewContext.value.duty_shift : "",
            };
          }
          return;
        }

        if (!session.value) {
          if (incomingSession && Object.keys(incomingSession).length) {
            session.value = incomingSession;
            if (background) {
              statusText.value = "检测到当前班次交接班数据已生成，正在加载审核内容...";
              await loadReviewData({
                background: false,
                mode: shouldPreferBootstrapLoad() ? "bootstrap" : "full",
              });
            }
          }
          return;
        }

        if (nextDisplayState.document_state?.should_reload_document) {
          const reloadMessage = String(
            nextDisplayState.document_state.detail_text
            || nextDisplayState.document_state.text
            || "检测到审核内容更新，正在同步最新内容...",
          ).trim();
          if (saving.value) {
            session.value = {
              ...(session.value || {}),
              ...(incomingSession || {}),
            };
            return;
          }
          if (dirty.value) {
            clearSaveTimers();
            beginRemoteSaveRefresh(reloadMessage);
            session.value = {
              ...(session.value || {}),
              ...(incomingSession || {}),
            };
            return;
          }
          if (background) {
            statusText.value = reloadMessage;
            await loadReviewData({
              background: false,
              mode: shouldPreferBootstrapLoad() ? "bootstrap" : "full",
            });
            return;
          }
        }

        if (!dirty.value && !saving.value) {
          session.value = {
            ...(session.value || {}),
            ...(incomingSession || {}),
          };
          staleRevisionConflict.value = false;
        }
      }

      function restartPollTimer() {
        if (pollTimer.value) {
          window.clearInterval(pollTimer.value);
          pollTimer.value = null;
        }
        pollTimer.value = window.setInterval(() => {
          if (backgroundLoadInFlight) return;
          void loadReviewData({ background: true });
        }, pollIntervalMs.value);
      }

      function hydrateFromPayload(payload, { fromBackground = false } = {}) {
        if (payload?.document_omitted) {
          applySnapshotPayload(payload);
          return;
        }
        const nextSession = payload?.session && typeof payload.session === "object" ? cloneDeep(payload.session) : null;
        const rawNextDocument = normalizeDocument(payload?.document || {});
        const nextDocument = fromBackground ? mergeInventoryFooterBlock(documentRef.value, rawNextDocument) : rawNextDocument;

        documentHydrating.value = true;
        building.value = String(payload?.building || nextSession?.building || "");
        documentRef.value = nextDocument;
        documentOmitted.value = Boolean(payload?.document_omitted);
        applyPayloadMeta(payload);
        if (nextDocument.sections.some(maintenanceRecurring.isMaintenanceSection)) {
          maintenanceRecurring.hydrateMaintenanceRecurring();
        }
        dirtyRegions.value = emptyDirtyRegions();
        outdoorTemperatureDirty.value = false;
        dirty.value = false;
        capacityLinkedDirty.value = false;
        staleRevisionConflict.value = false;
        errorText.value = "";
        if (!fromBackground) {
          needsRefresh.value = false;
          statusText.value = "";
        }
        syncingRemoteRevision.value = false;
        window.setTimeout(() => {
          documentHydrating.value = false;
        }, 0);
      }

      function applySnapshotPayload(payload = {}) {
        const nextSession = payload?.session && typeof payload.session === "object" ? cloneDeep(payload.session) : null;
        building.value = String(payload?.building || nextSession?.building || building.value || "");
        applyPayloadMeta(payload || {});
        if (payload?.review_ui && typeof payload.review_ui === "object") {
          pollIntervalMs.value = resolvePollInterval(payload.review_ui);
        }
        documentOmitted.value = Boolean(payload?.document_omitted);
        if (!statusText.value && documentOmitted.value && nextSession) {
          statusText.value = "已加载审核状态，正在载入交接班正文...";
        }
      }

      function applySavedDocumentPayload(payload = {}, payloadVersion = 0) {
        updateDocumentRevisionFromPayload(payload, payload?.session && typeof payload.session === "object" ? payload.session : null);
        if (documentMutationVersion.value !== payloadVersion) {
          return false;
        }
        const rawDocument = payload?.document && typeof payload.document === "object" ? payload.document : null;
        if (!rawDocument) {
          return false;
        }
        documentHydrating.value = true;
        documentRef.value = normalizeDocument(rawDocument);
        outdoorTemperatureDirty.value = false;
        window.setTimeout(() => {
          documentHydrating.value = false;
        }, 0);
        return true;
      }

      async function loadReviewData({ background = false, mode = "auto", deliveryPoll = false } = {}) {
        if (!buildingCode) {
          loading.value = false;
          errorText.value = "无效的楼栋审核页面地址";
          if (!background) {
            syncingRemoteRevision.value = false;
          }
          return false;
        }
        if (background && backgroundLoadInFlight) {
          return false;
        }
        if (background && (saving.value || loading.value || regenerating.value || (!deliveryPoll && confirming.value) || cloudSyncBusy.value || syncingRemoteRevision.value || downloading.value || capacityDownloading.value || capacityImageSending.value)) {
          return false;
        }
        const resolvedMode = background ? "status" : (mode === "bootstrap" ? "bootstrap" : "full");
        const requestSeq = ++latestLoadRequestSeq;
        const requestedParams = buildLoadParams();
        if (activeLoadController && typeof activeLoadController.abort === "function") {
          activeLoadController.abort();
        }
        clearMetaControllers();
        activeLoadController = createRequestController();
        if (background) {
          backgroundLoadInFlight = true;
        }
        try {
          if (!background) {
            loading.value = true;
          }
          if (resolvedMode === "bootstrap") {
            statusText.value = "正在加载审核状态...";
            errorText.value = "";
            try {
              const snapshotPayload = await getHandoverReviewSnapshotApi(
                buildingCode,
                requestedParams,
                buildRequestOptions(activeLoadController),
              );
              if (requestSeq === latestLoadRequestSeq) {
                applySnapshotPayload(snapshotPayload);
              }
            } catch (error) {
              if (isRequestAbort(error)) {
                return false;
              }
            }
            statusText.value = documentOmitted.value ? "已加载审核状态，正在载入交接班正文..." : "正在加载最新交接班内容...";
            let payload;
            try {
              payload = await getHandoverReviewBootstrapApi(
                buildingCode,
                requestedParams,
                buildRequestOptions(activeLoadController),
              );
            } catch (error) {
              if (isRequestAbort(error)) {
                return false;
              }
              errorText.value = String(error?.message || error || "交接班正文加载失败");
              statusText.value = documentOmitted.value
                ? "审核状态已加载，交接班正文暂未返回"
                : "交接班正文加载失败，请稍后重试";
              return false;
            }
            if (requestSeq !== latestLoadRequestSeq) {
              return false;
            }
            for (let attempt = 0; payload?.document_import?.pending && attempt < 12; attempt += 1) {
              statusText.value = "正在加载该班次的本机历史记录...";
              await new Promise((resolve) => window.setTimeout(resolve, 2000));
              if (requestSeq !== latestLoadRequestSeq) return false;
              payload = await getHandoverReviewBootstrapApi(buildingCode, requestedParams, buildRequestOptions(activeLoadController));
              if (requestSeq !== latestLoadRequestSeq) return false;
            }
            if (payload?.document_import?.error) errorText.value = payload.document_import.error;
            pollIntervalMs.value = resolvePollInterval(payload?.review_ui && typeof payload.review_ui === "object" ? payload.review_ui : {});
            restartPollTimer();
            hydrateFromPayload(payload, { fromBackground: false });
            statusText.value = "正在补充审核状态信息...";

            const statusController = createRequestController();
            if (statusController) {
              activeMetaControllers.push(statusController);
            }
            await Promise.allSettled([
              getHandoverReviewStatusApi(
                buildingCode,
                buildStatusParams(),
                buildRequestOptions(statusController),
              ).then(async (statusPayload) => {
                if (requestSeq !== latestLoadRequestSeq) {
                  return;
                }
                await applyStatusPayload(statusPayload, { background: false });
              }),
            ]);
            activeMetaControllers = [];
            if (
              requestSeq === latestLoadRequestSeq
              && !dirty.value
              && !saving.value
              && !syncingRemoteRevision.value
              && !errorText.value
              && statusText.value === "正在补充审核状态信息..."
            ) {
              statusText.value = "";
            }
            return true;
          }
          const payload = await (resolvedMode === "status" ? getHandoverReviewStatusApi : getHandoverReviewApi)(
            buildingCode,
            resolvedMode === "status" ? buildStatusParams() : buildLoadParams(),
            buildRequestOptions(activeLoadController),
          );
          if (requestSeq !== latestLoadRequestSeq) {
            return false;
          }
          if (resolvedMode === "status") {
            await applyStatusPayload(payload, { background: true });
            return true;
          }
          pollIntervalMs.value = resolvePollInterval(payload?.review_ui && typeof payload.review_ui === "object" ? payload.review_ui : {});
          restartPollTimer();
          hydrateFromPayload(payload, { fromBackground: false });
          return true;
        } catch (error) {
          if (isRequestAbort(error)) {
            return false;
          }
          if (!background) {
            errorText.value = String(error?.message || error || "加载失败");
            syncingRemoteRevision.value = false;
          }
          return false;
        } finally {
          if (background) {
            backgroundLoadInFlight = false;
          }
          if (requestSeq === latestLoadRequestSeq) {
            activeLoadController = null;
          }
          if (!background && requestSeq === latestLoadRequestSeq) {
            loading.value = false;
          }
        }
      }

      function markSubstation110kvDirty() {
        if (!session.value) return;
        clearSubstation110kvIdleReleaseTimer();
        substation110kvLocalVersion += 1;
        substation110kvDirty.value = true;
        dirty.value = true;
        statusText.value = "110KV变电站待自动保存";
        scheduleSubstation110kvAutoSave();
      }

      function updateSubstation110kvCell(rowIndex, key, value) {
        if (substation110kvReadonly.value) return;
        const fieldKey = String(key || "");
        if (!SUBSTATION_110KV_VALUE_KEYS.includes(fieldKey)) return;
        const currentRow = substation110kvBlock.value?.rows?.[rowIndex];
        const nextValue = String(value ?? "");
        if (!currentRow || String(currentRow[fieldKey] ?? "") === nextValue) return;
        const block = cloneDeep(substation110kvBlock.value);
        const row = block.rows?.[rowIndex];
        if (!row || String(row[fieldKey] ?? "") === nextValue) return;
        row[fieldKey] = nextValue;
        sharedBlocks.value = { ...sharedBlocks.value, substation_110kv: block };
        markSubstation110kvDirty();
        scheduleSubstation110kvPreviewSync();
      }

      function valuesAfterRowLabel(cells, label) {
        const labelIndex = cells.findIndex((cell) => String(cell || "").trim() === label);
        if (labelIndex < 0) return [];
        return cells
          .slice(labelIndex + 1)
          .map((cell) => String(cell ?? "").trim())
          .filter((cell) => cell !== "");
      }

      function pasteSubstation110kvTable(event) {
        if (substation110kvReadonly.value) return;
        const text = String(event?.clipboardData?.getData("text/plain") || "").trim();
        if (!text) return;
        const lines = text.split(/\r?\n/).map((line) => line.split("\t"));
        const nextBlock = cloneDeep(substation110kvBlock.value);
        let changed = false;
        let recognized = false;
        nextBlock.rows = nextBlock.rows.map((row) => {
          const matchedLine = lines.find((cells) => cells.some((cell) => String(cell || "").trim() === row.label));
          if (!matchedLine) return row;
          recognized = true;
          const values = valuesAfterRowLabel(matchedLine, row.label);
          if (!values.length) return row;
          const nextRow = { ...row };
          let rowChanged = false;
          SUBSTATION_110KV_VALUE_KEYS.forEach((key, index) => {
            const nextValue = values[index] ?? "";
            if (String(nextRow[key] ?? "") !== nextValue) {
              nextRow[key] = nextValue;
              rowChanged = true;
            }
          });
          if (!rowChanged) return row;
          changed = true;
          return nextRow;
        });
        if (!changed) {
          statusText.value = recognized ? "110KV变电站内容无变化" : "未识别到110KV变电站表格行";
          return;
        }
        sharedBlocks.value = { ...sharedBlocks.value, substation_110kv: nextBlock };
        markSubstation110kvDirty();
        scheduleSubstation110kvPreviewSync();
      }

      function updateCoolingPumpPressure(rowIndex, key, value) {
        const rows = documentRef.value?.cooling_pump_pressures?.rows;
        if (!Array.isArray(rows) || !rows[rowIndex]) return;
        if (!["inlet_pressure", "outlet_pressure"].includes(String(key || ""))) return;
        const nextValue = String(value ?? "");
        if (String(rows[rowIndex][key] ?? "") === nextValue) return;
        rows[rowIndex][key] = nextValue;
        trackInspectionPressure(rows[rowIndex], key);
        markDocumentDirty({ region: "cooling_pump_pressures" });
      }

      function updatePrimaryPumpPressure(rowIndex, key, value) {
        const rows = documentRef.value?.cooling_pump_pressures?.primary_rows;
        if (!Array.isArray(rows) || !rows[rowIndex]) return;
        if (!["inlet_pressure", "outlet_pressure"].includes(String(key || ""))) return;
        const nextValue = String(value ?? "");
        if (String(rows[rowIndex][key] ?? "") === nextValue) return;
        rows[rowIndex][key] = nextValue;
        trackInspectionPressure(rows[rowIndex], key);
        markDocumentDirty({ region: "cooling_pump_pressures" });
      }

      function updateSecondaryPumpPressure(rowIndex, key, value) {
        const rows = documentRef.value?.cooling_pump_pressures?.secondary_rows;
        if (!Array.isArray(rows) || !rows[rowIndex]) return;
        if (!["inlet_pressure", "outlet_pressure"].includes(String(key || ""))) return;
        const nextValue = String(value ?? "");
        if (String(rows[rowIndex][key] ?? "") === nextValue) return;
        rows[rowIndex][key] = nextValue;
        trackInspectionPressure(rows[rowIndex], key);
        markDocumentDirty({ region: "cooling_pump_pressures" });
      }

      function updateCoolingTowerLevel(rowIndex, value) {
        const rows = documentRef.value?.cooling_pump_pressures?.rows;
        if (!Array.isArray(rows) || !rows[rowIndex]) return;
        const nextValue = String(value ?? "");
        if (String(rows[rowIndex].cooling_tower_level ?? "") === nextValue) return;
        rows[rowIndex].cooling_tower_level = nextValue;
        markDocumentDirty({ region: "cooling_pump_pressures" });
      }

      function updateCoolingTankValue(zone, key, value) {
        const normalizedZone = String(zone || "").trim().toLowerCase();
        if (!["west", "east"].includes(normalizedZone)) return;
        if (!["temperature", "level"].includes(String(key || ""))) return;
        const pressures = documentRef.value?.cooling_pump_pressures;
        if (!pressures || typeof pressures !== "object") return;
        pressures.tanks = pressures.tanks && typeof pressures.tanks === "object" ? pressures.tanks : {};
        const current = pressures.tanks[normalizedZone] && typeof pressures.tanks[normalizedZone] === "object"
          ? pressures.tanks[normalizedZone]
          : {
              zone: normalizedZone,
              zone_label: normalizedZone === "east" ? "东区" : "西区",
              temperature: "",
              level: "",
            };
        const nextValue = String(value ?? "");
        if (String(current[key] ?? "") === nextValue) return;
        pressures.tanks[normalizedZone] = {
          ...current,
          zone: normalizedZone,
          zone_label: current.zone_label || (normalizedZone === "east" ? "东区" : "西区"),
          [key]: nextValue,
        };
        markDocumentDirty({ region: "cooling_pump_pressures" });
      }

      function updateCapacityRoomInput(rowIndex, key, value) {
        const rows = documentRef.value?.capacity_room_inputs?.rows;
        if (!Array.isArray(rows) || !rows[rowIndex]) return;
        const normalizedKey = String(key || "").trim();
        const cellKeyByValueKey = {
          total_cabinets: "total_cell",
          powered_cabinets: "powered_cell",
          aircon_started: "aircon_cell",
        };
        if (!Object.prototype.hasOwnProperty.call(cellKeyByValueKey, normalizedKey)) return;
        const nextValue = String(value ?? "");
        if (String(rows[rowIndex][normalizedKey] ?? "") === nextValue) return;
        rows[rowIndex][normalizedKey] = nextValue;
        const cellName = String(rows[rowIndex][cellKeyByValueKey[normalizedKey]] || "").trim().toUpperCase();
        markDocumentDirty({ region: "capacity_room_inputs", capacityCell: cellName });
        if (normalizedKey === "powered_cabinets" && session.value?.building === "A楼") {
          const byRoom = new Map(rows.map((row) => [String(row.room).toUpperCase(), row]));
          let total = 0;
          for (const room of ["M1", "M2", "M3", "M4", "M5", "M6", "203", "303", "403"]) {
            const raw = String(byRoom.get(room)?.powered_cabinets ?? "").trim().replace(/[,，]/g, "");
            const text = raw || (room.startsWith("M") ? "" : "0");
            if (!/^\d+(?:\.0+)?$/.test(text)) return;
            total += Number(text);
          }
          for (const block of documentRef.value.fixed_blocks || []) {
            for (const field of block.fields || []) {
              if (field.cell !== "D13") continue;
              field.value = String(total);
              field.read_only = true;
              markDocumentDirty({ region: "fixed_blocks", capacityCell: "D13" });
            }
          }
        }
      }

      async function saveSubstation110kvIfNeeded(options = {}) {
        const { allowFailure = false } = options || {};
        const buildFailure = (message) => {
          const text = String(message || "110KV变电站未保存，请稍后重试").trim();
          const isSharedLockConflict = text.includes("正在其他楼栋") || text.includes("正在其他");
          if (allowFailure && isSharedLockConflict) {
            stopSubstation110kvLocalEditing(text, { reloadLatest: true });
            return { ok: true, saved: false, skipped: true, reason: "shared_lock_conflict", warning: text };
          }
          if (allowFailure) {
            statusText.value = text;
            errorText.value = "";
          } else {
            errorText.value = text;
            statusText.value = "110KV变电站保存失败，请处理后重试。";
          }
          refreshDirtyFlagFromRegions();
          return { ok: false, partial: Boolean(allowFailure), error: text };
        };
        if (!substation110kvDirty.value) return { ok: true, saved: false };
        const locked = await ensureSubstation110kvLock();
        if (!locked) return buildFailure("110KV变电站正在其他楼栋编辑，普通内容可继续保存，110KV本次未保存。");
        const saved = await flushSubstation110kvAutoSave();
        if (!saved || substation110kvDirty.value) {
          if (allowFailure && !substation110kvDirty.value) {
            const text = "110KV变电站正在其他楼栋编辑，本次110KV未保存，普通内容可继续保存。";
            return { ok: true, saved: false, skipped: true, reason: "shared_lock_conflict", warning: text };
          }
          return buildFailure("110KV变电站仍有未保存修改，本次仅使用服务器已提交版本。");
        }
        try {
          await releaseSubstation110kvLock();
          return { ok: true, saved: true };
        } catch (error) {
          return buildFailure(String(error?.message || error || "110KV变电站锁释放失败"));
        }
      }

      async function saveDocument(options = {}) {
        const { reason = "manual", allowSubstationFailure = false } = options || {};
        if (saving.value || regenerating.value || confirming.value || attachmentDeliveryBusy.value || capacityImageSending.value || documentHydrating.value || syncingRemoteRevision.value || !session.value) return false;
        if (staleRevisionConflict.value) {
          beginRemoteSaveRefresh();
          return false;
        }
        const hasDocumentDirty = hasReviewDocumentDirty();
        const hasSubstationDirty = Boolean(substation110kvDirty.value);
        if (!hasDocumentDirty && !hasSubstationDirty) {
          clearSaveTimers();
          dirty.value = false;
          statusText.value = isHistoryMode.value ? "历史交接班日志已保存" : "已保存";
          return true;
        }
        const payloadVersion = documentMutationVersion.value;
        clearSaveTimers();
        saving.value = true;
        errorText.value = "";
        if (hasDocumentDirty) {
          const locked = await ensureEditingLock();
          if (!locked) {
            saving.value = false;
            errorText.value = "当前审核页编辑锁获取失败，请确认没有其他终端编辑后重试";
            statusText.value = "保存失败，请处理后重试。";
            return false;
          }
        }
        const payloadDirtyRegions = cloneDirtyRegions(dirtyRegions.value);
        statusText.value = "正在保存审核内容...";
        try {
          let documentSaved = false;
          let saveStatus = null;
          if (hasDocumentDirty) {
            compactDocumentSectionRows(documentRef.value);
            const pressureSessionId = session.value.session_id;
            const trackedPressures = inspectionPressureEdits.get(pressureSessionId);
            const pressureEdits = Object.fromEntries(trackedPressures || []);
            const response = await saveHandoverReviewApi(buildingCode, {
              session_id: pressureSessionId,
              base_revision: currentDocumentRevision(),
              client_id: reviewClientId,
              document: { ...documentRef.value, _inspection_pressure_touched: pressureEdits },
              dirty_regions: payloadDirtyRegions,
              shared_outdoor_temperature_dirty: outdoorTemperatureDirty.value,
            });
            if (trackedPressures) {
              for (const [field, edit] of Object.entries(pressureEdits)) {
                if (trackedPressures.get(field) === edit) trackedPressures.delete(field);
              }
              if (!trackedPressures.size) inspectionPressureEdits.delete(pressureSessionId);
            }
            applyPayloadMeta(response || {});
            applySavedDocumentPayload(response || {}, payloadVersion);
            broadcastHandoverReviewStatusChange(response || {});
            saveStatus = response?.save_status && typeof response.save_status === "object"
              ? response.save_status
              : null;
            documentSaved = true;
            if (documentMutationVersion.value === payloadVersion) {
              dirtyRegions.value = emptyDirtyRegions();
              capacityLinkedDirty.value = false;
              outdoorTemperatureDirty.value = false;
              refreshDirtyFlagFromRegions();
            } else {
              dirty.value = true;
              statusText.value = "保存过程中有新的修改，请再次保存后继续。";
              return false;
            }
          }
          const sharedResult = await saveSubstation110kvIfNeeded({
            allowFailure: Boolean(allowSubstationFailure || documentSaved),
          });
          if (!sharedResult.ok) {
            if (documentSaved || allowSubstationFailure) {
              refreshDirtyFlagFromRegions();
              if (documentSaved) {
                staleRevisionConflict.value = false;
                needsRefresh.value = false;
              }
              statusText.value = documentSaved
                ? "普通内容已保存，110KV变电站未保存；本次后续操作将使用服务器已提交版本。"
                : "110KV变电站未保存；本次后续操作将使用服务器已提交版本。";
              return true;
            }
            return false;
          }
          refreshDirtyFlagFromRegions();
          staleRevisionConflict.value = false;
          needsRefresh.value = false;
          statusText.value = sharedResult.skipped
            ? "普通内容已保存；110KV变电站正在其他楼栋编辑，本次110KV未保存。"
            : (String(saveStatus?.state_text || "").trim()
              || (isHistoryMode.value ? "历史交接班日志已保存" : "已保存"));
          return true;
        } catch (error) {
          if (isRevisionConflictError(error)) {
            beginRemoteSaveRefresh();
            await loadReviewData({
              background: false,
              mode: shouldPreferBootstrapLoad() ? "bootstrap" : "full",
            });
            statusText.value = "已同步最新审核内容";
            return false;
          }
          errorText.value = String(error?.message || error || "保存失败");
          statusText.value = "保存失败，请处理后重试。";
          return false;
        } finally {
          saving.value = false;
        }
      }

      const maintenanceRecurring = createMaintenanceRecurringHelpers({
        ref, session, buildingCode, reviewClientId, ensureEditingLock, statusText,
        isBusy: () => saving.value || regenerating.value || syncingRemoteRevision.value || eventSectionsRefreshing.value || loading.value,
        getApi: getMaintenanceRecurringApi, saveApi: saveMaintenanceRecurringApi,
        deleteApi: deleteMaintenanceRecurringApi,
      });

      const {
        markDocumentDirty,
        updateFixedField,
        updateSectionCell,
        addSectionRow,
        removeSectionRow,
        canTransferSectionRowToOtherImportantWork,
        transferSectionRowToOtherImportantWork,
        updateFooterCell,
        addFooterRow,
        removeFooterRow,
      } = createHandoverReviewDocumentEditHelpers({
        documentRef,
        session,
        dirtyRegions,
        capacityTrackedCellSet,
        capacityLinkedDirty,
        documentMutationVersion,
        dirty,
        staleRevisionConflict,
        clearSaveTimers,
        beginRemoteSaveRefresh,
        isHistoryMode,
        statusText,
        touchEditingIntent,
        blankRow,
        hasSectionRowContent,
        footerRowHasContent,
        blankFooterInventoryRowWithDefaults,
        resolveFooterAutoFillCells,
        blankFooterInventoryRow,
        onFixedFieldChanged: ({ cell }) => {
          if (OUTDOOR_TEMPERATURE_CELLS.includes(String(cell || "").trim().toUpperCase())) {
            outdoorTemperatureDirty.value = true;
          }
        },
      });

      const {
        switchToSession,
        onHistorySelectionChange,
        returnToLatestSession,
        toggleConfirm,
        retryCloudSheetSync,
        updateHistoryCloudSync,
        downloadCurrentReviewFile,
        downloadCurrentCapacityReviewFile,
        sendCurrentCapacityImage,
        regenerateCurrentHandover,
        refreshData,
        saveCurrentReview,
      } = createHandoverReviewActionHelpers({
        session,
        reviewContext,
        building,
        buildingCode,
        dirty,
        saving,
        confirming,
        cloudSyncBusy,
        syncingRemoteRevision,
        needsRefresh,
        staleRevisionConflict,
        downloading,
        capacityDownloading,
        capacityImageSending,
        regenerating,
        attachmentDelivery,
        attachmentGenerationId,
        preparingDelivery,
        retryingCloudSync,
        updatingHistoryCloudSync,
        activeRouteSelection,
        selectedSessionId,
        latestSessionId,
        isHistoryMode,
        statusText,
        errorText,
        reviewClientId,
        returnToLatestActionBase,
        confirmActionBase,
        confirmActionVm,
        retryCloudSyncActionBase,
        retryCloudSyncActionVm,
        updateHistoryCloudSyncActionBase,
        updateHistoryCloudSyncActionVm,
        downloadActionBase,
        downloadActionVm,
        capacityDownloadActionBase,
        capacityDownloadActionVm,
        capacityImageSendActionBase,
        capacityImageSendActionVm,
        regenerateActionBase,
        regenerateActionVm,
        refreshActionBase,
        refreshActionVm,
        clearSaveTimers,
        saveDocument,
        ensureEditingLock,
        releaseCurrentLock,
        loadReviewData,
        shouldPreferBootstrapLoad,
        beginRemoteSaveRefresh,
        isRevisionConflictError,
        applyPayloadMeta,
        broadcastHandoverReviewStatusChange,
        resolveOperationFeedbackText,
        syncReviewSelectionToUrl,
        confirmHandoverReviewApi,
        retryHandoverReviewCloudSyncApi,
        updateHandoverReviewCloudSyncApi,
        prepareHandoverReviewCapacityImageApi,
        prepareHandoverReviewDeliveryApi,
        sendHandoverReviewCapacityImageApi,
        regenerateHandoverReviewApi,
        regenerateHandoverReviewFromFilesApi,
        buildHandoverReviewDownloadUrl,
        buildHandoverReviewCapacityDownloadUrl,
        buildHandoverReviewDeliveryDownloadUrl,
        triggerBrowserDownload,
      });

      function historyDownloadRegenerating(item) {
        return Boolean(item?.session_id && item.session_id === session.value?.session_id
          && (regenerating.value || downloadActionBase.value.reasonCode === "regenerating"));
      }

      async function downloadHistoryReviewFile(item) {
        const sessionId = String(item?.session_id || "").trim();
        if (!sessionId || !item?.has_output_file) {
          statusText.value = "当前历史记录没有可下载的交接班日志文件";
          return;
        }
        if (saving.value || historyDownloadRegenerating(item) || confirming.value || preparingDelivery.value || cloudSyncBusy.value || syncingRemoteRevision.value || capacityImageSending.value || downloading.value) {
          statusText.value = "请先等待当前保存或同步完成后再下载。";
          return;
        }
        if (sessionId === String(session.value?.session_id || "").trim() && dirty.value) {
          const saved = await saveDocument({ reason: "history_download", allowSubstationFailure: true });
          if (!saved) return;
        }
        downloading.value = true;
        errorText.value = "";
        statusText.value = "正在下载历史交接班日志...";
        try {
          const url = buildHandoverReviewDownloadUrl(buildingCode, sessionId, {
            client_id: reviewClientId,
            ts: Date.now(),
          });
          const result = await triggerBrowserDownload(url, item.output_file || "历史交接班日志.xlsx");
          statusText.value = result?.warning
            ? `历史交接班日志已下载，但部分填充失败：${result.warning}`
            : "历史交接班日志已下载";
        } catch (error) {
          if (isRevisionConflictError(error)) {
            await refreshData();
            statusText.value = "已同步最新审核内容，请重新下载历史文件。";
            return;
          }
          errorText.value = String(error?.message || error || "历史交接班日志下载失败");
          statusText.value = "历史交接班日志下载失败";
        } finally {
          downloading.value = false;
        }
      }

      async function downloadHistoryCapacityFile(item) {
        const sessionId = String(item?.session_id || "").trim();
        if (!sessionId || !item?.has_capacity_output_file) {
          statusText.value = "当前历史记录没有可下载的容量报表文件";
          return;
        }
        if (saving.value || historyDownloadRegenerating(item) || confirming.value || preparingDelivery.value || cloudSyncBusy.value || syncingRemoteRevision.value || capacityDownloading.value || capacityImageSending.value) {
          statusText.value = "请先等待当前保存或同步完成后再下载。";
          return;
        }
        if (sessionId === String(session.value?.session_id || "").trim() && dirty.value) {
          const saved = await saveDocument({ reason: "history_capacity_download", allowSubstationFailure: true });
          if (!saved) return;
        }
        capacityDownloading.value = true;
        errorText.value = "";
        statusText.value = "正在下载历史容量报表...";
        try {
          const url = buildHandoverReviewCapacityDownloadUrl(buildingCode, sessionId, {
            client_id: reviewClientId,
            ts: Date.now(),
          });
          const result = await triggerBrowserDownload(url, item.capacity_output_file || "历史交接班容量报表.xlsx");
          statusText.value = result?.warning
            ? `历史容量报表已下载，但部分填充失败：${result.warning}`
            : "历史容量报表已下载";
        } catch (error) {
          if (isRevisionConflictError(error)) {
            await refreshData();
            statusText.value = "已同步最新审核内容，请重新下载历史文件。";
            return;
          }
          errorText.value = String(error?.message || error || "历史容量报表下载失败");
          statusText.value = "历史容量报表下载失败";
        } finally {
          capacityDownloading.value = false;
        }
      }

      onMounted(async () => {
        if (typeof window !== "undefined") {
          window.addEventListener("beforeunload", handleWindowBeforeUnload);
          window.addEventListener("storage", handleReviewStatusBroadcast);
        }
        syncReviewSelectionToUrl({
          sessionId: activeRouteSelection.value.sessionId,
          isLatest: !activeRouteSelection.value.sessionId,
        });
        const useBootstrap = shouldPreferBootstrapLoad();
        await loadReviewData({ background: false, mode: useBootstrap ? "bootstrap" : "full" });
        if (typeof window !== "undefined") {
          window.setTimeout(() => {
            void ensureHistoryLoaded();
          }, 800);
        } else {
          void ensureHistoryLoaded();
        }
      });

      onBeforeUnmount(() => {
        clearSaveTimers();
        clearHeartbeatTimer();
        clearSubstation110kvIdleReleaseTimer();
        if (!substation110kvDirty.value) {
          clearSubstation110kvAutoSaveTimer();
        }
        clearMetaControllers();
        if (activeLoadController && typeof activeLoadController.abort === "function") {
          activeLoadController.abort();
          activeLoadController = null;
        }
        if (pollTimer.value) {
          window.clearInterval(pollTimer.value);
          pollTimer.value = null;
        }
        if (typeof window !== "undefined") {
          window.removeEventListener("beforeunload", handleWindowBeforeUnload);
          window.removeEventListener("storage", handleReviewStatusBroadcast);
        }
        void releaseCurrentLock();
        if (!substation110kvDirty.value) {
          void releaseSubstation110kvLock();
        }
      });

      return {
        loading,
        inspectionPointsUrl,
        saving,
        downloading,
        capacityDownloading,
        capacityImageSending,
        regenerating,
        attachmentDelivery,
        attachmentGenerationId,
        preparingDelivery,
        uploadedHandoverSource,
        uploadedCapacitySource,
        confirming,
        retryingCloudSync,
        updatingHistoryCloudSync,
        eventSectionsRefreshing,
        cloudSyncBusy,
        ...maintenanceRecurring,
        dirty,
        needsRefresh,
        errorText,
        statusText,
        building,
        session,
        reviewContext,
        documentOmitted,
        document: documentRef,
        batchStatus,
        historyState,
        historySessions,
        historyLoading,
        historyLoaded,
        selectedSessionId,
        selectedSessionInHistoryList,
        selectedSessionIdInListOrEmpty,
        historySelectorHint,
        isHistoryMode,
        currentDutyDateText,
        currentDutyShiftText,
        selectedDutyDate,
        selectedDutyShift,
        selectionBusy,
        selectDutyContext,
        currentModeText,
        reviewPendingTitle,
        reviewPendingMessage,
        showReturnToLatestAction,
        showRefreshAction,
        showSaveAction,
        showDownloadAction,
        showCapacityDownloadAction,
        showCapacityImageSendAction,
        showRegenerateAction,
        showConfirmAction,
        showRetryCloudSyncAction,
        showUpdateHistoryCloudSyncAction,
        sessionSummary,
        reviewSaveBadge,
        refreshActionVm,
        saveActionVm,
        downloadActionVm,
        capacityDownloadActionVm,
        capacityImageSendActionVm,
        regenerateActionVm,
        retryCloudSyncActionVm,
        updateHistoryCloudSyncActionVm,
        returnToLatestActionVm,
        reviewCloudSheetVm,
        reviewCloudSheetUrl,
        capacitySync,
        capacityDownloadDisabled,
        substation110kvBlock,
        substation110kvRenderKey,
        substation110kvReadonly,
        substation110kvLockedByOther,
        substation110kvMetaText,
        substation110kvLockText,
        coolingPumpPressureRows,
        primaryPumpPressureRows,
        secondaryPumpPressureRows,
        coolingTankRows,
        handoverPersonOptions,
        sectionPersonOptions,
        engineerDirectoryLoading,
        engineerDirectoryError,
        reviewHeaderBadges,
        reviewStatusBanners,
        attachmentDeliveryGate,
        attachmentDeliveryUi,
        attachmentDeliveryBadges,
        attachmentDeliveryBusy,
        showAttachmentDeliveryRetry,
        attachmentDeliveryRecordUrl,
        attachmentDeliveryErrorText,
        confirmActionVm,
        syncingRemoteRevision,
        onHistorySelectionChange,
        returnToLatestSession,
        ensureHistoryLoaded,
        historyDownloadRegenerating,
        downloadHistoryReviewFile,
        downloadHistoryCapacityFile,
        updateHistoryCloudSync,
        updateFixedField,
        updateSectionCell,
        addSectionRow,
        removeSectionRow,
        isEventRefreshSection,
        refreshEventSectionFromBitable,
        findSectionPersonColumn,
        isSectionPersonColumn,
        selectedSectionPersonValues,
        updateSectionPersonSelection,
        fillSectionPeople,
        toggleSectionPerson,
        sectionPersonActive,
        isFooterHandoverPersonColumn,
        toggleFooterHandoverPerson,
        footerPersonActive,
        ensureEngineerDirectoryLoaded,
        canTransferSectionRowToOtherImportantWork,
        transferSectionRowToOtherImportantWork,
        updateFooterCell,
        addFooterRow,
        removeFooterRow,
        ensureSubstation110kvLock,
        updateSubstation110kvCell,
        pasteSubstation110kvTable,
        updateCoolingPumpPressure,
        updatePrimaryPumpPressure,
        updateSecondaryPumpPressure,
        updateCoolingTowerLevel,
        updateCoolingTankValue,
        updateCapacityRoomInput,
        saveCurrentReview,
        toggleConfirm,
        prepareAttachmentDelivery: toggleConfirm,
        retryCloudSheetSync: () => retryCloudSheetSync(getJobApi),
        downloadCurrentReviewFile,
        downloadCurrentCapacityReviewFile,
        sendCurrentCapacityImage: () => sendCurrentCapacityImage(getJobApi),
        regenerateCurrentReview: () => regenerateCurrentHandover(getJobApi),
        generateFromUploadedSources: () => regenerateCurrentHandover(getJobApi, {
          handover: uploadedHandoverSource.value, capacity: uploadedCapacitySource.value,
        }),
        refreshData,
      };
    },
    template: HANDOVER_REVIEW_TEMPLATE,
  }).mount("#app");
}



