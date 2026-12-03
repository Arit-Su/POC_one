<script setup>
// <script setup> is the modern, compact way to write a Vue 3 component.
// Everything here runs once when the component loads.
import { ref, onMounted } from 'vue'

// `alerts` is reactive state: when it changes, the template re-renders.
const alerts = ref([])
const error = ref('')

// loadAlerts() calls our Go alerts API and stores the JSON rows.
async function loadAlerts() {
  try {
    const res = await fetch('http://localhost:8090/alerts')
    if (!res.ok) throw new Error('HTTP ' + res.status)
    alerts.value = await res.json()
    error.value = ''
  } catch (e) {
    error.value = String(e)
  }
}

// onMounted runs once after the page is on screen -> do the first fetch,
// then poll every 2s so new alerts appear automatically.
onMounted(() => {
  loadAlerts()
  setInterval(loadAlerts, 2000)
})
</script>

<template>
  <div class="wrap">
    <h1>Event → Alert POC</h1>
    <p class="sub">Live alerts from Postgres (populated by the Go pipeline).</p>

    <p v-if="error" class="err">Could not load alerts: {{ error }}</p>
    <p v-else-if="alerts.length === 0" class="muted">
      No alerts yet. Run <code>make emit-server-update</code> to send one event.
    </p>

    <ul class="list">
      <li v-for="a in alerts" :key="a.id" class="card">
        <div class="row">
          <span class="badge">{{ a.source_type }}</span>
          <span class="sev">{{ a.severity }}</span>
        </div>
        <div class="msg">{{ a.message }}</div>
        <div class="meta">
          source: {{ a.source_name || '—' }} ({{ a.source_id }})
        </div>
        <!-- Deep link: console root + the source_url path from the event. -->
        <a class="link" :href="'https://console.local/#' + a.source_url" target="_blank">
          https://console.local/#{{ a.source_url }}
        </a>
      </li>
    </ul>
  </div>
</template>

<style>
body { font-family: system-ui, sans-serif; background: #0f1117; color: #e6e6e6; margin: 0; }
.wrap { max-width: 720px; margin: 40px auto; padding: 0 16px; }
h1 { margin: 0 0 4px; }
.sub { color: #9aa0a6; margin: 0 0 24px; }
.muted { color: #9aa0a6; }
.err { color: #ff6b6b; }
.list { list-style: none; padding: 0; display: grid; gap: 12px; }
.card { background: #1a1d26; border: 1px solid #2a2f3a; border-radius: 10px; padding: 14px 16px; }
.row { display: flex; justify-content: space-between; align-items: center; }
.badge { background: #223; color: #8ab4ff; border: 1px solid #33f; border-radius: 6px; padding: 2px 8px; font-size: 12px; }
.sev { color: #ffcc66; font-size: 12px; }
.msg { margin: 8px 0; font-weight: 600; }
.meta { color: #9aa0a6; font-size: 13px; margin-bottom: 8px; }
.link { color: #8ab4ff; font-size: 13px; word-break: break-all; }
</style>