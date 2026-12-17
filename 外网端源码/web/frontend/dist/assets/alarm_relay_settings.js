const states = {
  not_requested: "尚未发起配对", connecting: "正在联系灯塔", pending: "等待灯塔管理员确认",
  paired: "已配对", paused: "已配对，灯塔总开关关闭", internal_unavailable: "已配对，等待内网 HTTP 桥接",
  unreachable: "连接未确认，请核对灯塔地址和网络", identity_changed: "设备身份已变化，请核对原配对",
  invalid_config: "联动配置或运行身份异常", legacy: "沿用原连接，无需配对",
};

export const alarmRelaySettings = {
  data: () => ({
    settings: null, draft: { address: "", enabled: false, revision: 0 },
    busy: false, error: "", message: "", timer: null, requestController: null,
  }),
  computed: {
    dirty() {
      return !!this.settings && (this.draft.address.trim() !== this.settings.address || this.draft.enabled !== this.settings.enabled);
    },
    stale() { return !!this.settings && this.draft.revision !== this.settings.revision; },
    canPair() {
      return this.settings && this.settings.address && this.settings.mode !== "legacy" && !this.dirty && !this.stale;
    },
    pairLabel() { return states[this.settings?.pair_state] || states.not_requested; },
  },
  methods: {
    adopt(data, replace) {
      this.settings = data;
      if (replace) this.draft = { address: data.address, enabled: data.enabled, revision: data.revision };
    },
    async request(action = "read") {
      const write = action === "save" || action === "pair";
      if (this.busy || write && this.stale || !write && this.requestController) return;
      this.requestController?.abort();
      if (write) {
        this.busy = true;
        this.error = this.message = "";
      }
      const controller = new AbortController();
      this.requestController = controller;
      const deadline = setTimeout(() => controller.abort(), 6000);
      try {
        const response = await fetch(action === "pair" ? "/api/alarm-link/pair" : "/api/alarm-link", {
          method: action === "save" ? "PUT" : action === "pair" ? "POST" : "GET",
          cache: "no-store",
          headers: { "X-Alarm-Console": "1", ...(write ? {"Content-Type": "application/json"} : {}) },
          signal: controller.signal,
          ...(write ? {body: JSON.stringify(action === "save" ? this.draft : {revision: this.draft.revision})} : {}),
        });
        const data = await response.json();
        if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "告警联动设置暂不可用，请刷新。");
        if (!Number.isInteger(data.revision) || typeof data.enabled !== "boolean") throw new Error("告警联动状态返回不完整。");
        if (this.requestController !== controller) return;
        this.adopt(data, write || action === "reload" || !this.dirty && !this.stale);
        if (action !== "poll") this.error = "";
        if (action === "save") this.message = data.enabled ? "转发已开启。" : "设置已保存，转发已关闭。";
        if (action === "pair") this.message = "配对申请正在发送，请在灯塔核对设备识别码。";
      } catch (error) {
        if (this.requestController === controller && action !== "poll") this.error = error.name === "AbortError" ? "读取超时，请重试。" : error.message;
      } finally {
        clearTimeout(deadline);
        if (this.requestController === controller) {
          this.requestController = null;
          this.busy = false;
        }
      }
    },
  },
  mounted() {
    void this.request();
    this.timer = setInterval(() => {
      if (!document.hidden) void this.request("poll");
    }, 3500);
  },
  beforeUnmount() {
    clearInterval(this.timer);
    this.requestController?.abort();
  },
  template: `
    <section class="content-card config-panel-card config-panel-card-wide" aria-labelledby="alarm-relay-heading">
      <div id="alarm-relay-heading" class="section-title" role="heading" aria-level="3">告警联动</div>
      <form v-if="settings" @submit.prevent="request('save')">
        <div class="config-form-grid two-col">
          <label class="form-row"><span class="label">灯塔局域网地址</span>
            <input type="text" inputmode="url" autocomplete="off" spellcheck="false"
                   placeholder="http://192.168.x.x:18766" v-model.trim="draft.address" :disabled="busy" />
          </label>
          <label class="form-row"><span class="label">启用告警转发</span>
            <input type="checkbox" v-model="draft.enabled" :disabled="busy" />
            <span class="hint">当前{{ settings.enabled ? '已开启' : '已关闭' }}</span>
          </label>
        </div>
        <div class="status-metric-grid-compact">
          <div class="status-metric-card compact">
            <div class="status-metric-label">设备识别码</div>
            <code>{{ settings.fingerprint || '—' }}</code>
          </div>
          <div class="status-metric-card compact">
            <div class="status-metric-label">配对状态</div>
            <div role="status">{{ pairLabel }}</div>
          </div>
        </div>
        <div class="btn-line">
          <button type="submit" class="btn btn-primary" :disabled="busy || !dirty || stale">保存联动设置</button>
          <button type="button" class="btn btn-ghost" :disabled="busy || !canPair" @click="request('pair')">发起配对</button>
          <button type="button" class="btn btn-ghost" :disabled="busy || dirty || stale" @click="request()">刷新状态</button>
        </div>
        <p v-if="stale" class="hint" role="alert">
          配置已更新，请重新读取后再保存。
          <button type="button" class="btn btn-ghost" :disabled="busy" @click="request('reload')">放弃草稿并重新读取</button>
        </p>
        <p v-if="settings.mode !== 'legacy'" class="hint">发起后，在灯塔「告警自动通报 → 首次接入」核对设备识别码并确认设备。</p>
      </form>
      <button v-else type="button" class="btn btn-ghost" :disabled="!!requestController" @click="request()">读取联动设置</button>
      <p v-if="error" class="hint" role="alert">{{ error }}</p>
      <p v-else-if="message" class="hint" role="status">{{ message }}</p>
    </section>`,
};
