'use strict';

// ============================================================
// NSS UNIT 72 BLOOD APP — Instant Direct Alert PWA (Zero Approval)
// 1-Click Patient-Details-Only WhatsApp Broadcast to Matching Group
// Real-Time SSE + Media-Channel Warning Siren Alarm + Slot Lock
// ============================================================

const STORAGE_KEYS = {
    donors: 'nss_donors',
    requests: 'nss_requests',
    camp: 'nss_camp',
    daily: 'nss_daily_donations',
    post: 'nss_post_donations',
    bin: 'nss_recycle_bin',
    acadClosed: 'nss_academic_closed_date',
    acadPass: 'nss_academic_password',
    adminUser: 'admin_username',
    adminPass: 'admin_password',
    waConfig: 'nss_wa_approver_config',
    myDonorRoll: 'nss_my_donor_roll',
    lastAlarmTs: 'nss_last_seen_alarm_ts'
};

const STATUS = {
    ACTIVE: 'Active',
    FULFILLED: 'Fulfilled',
    CLOSED: 'Closed'
};

const COMPATIBLE_MAP = {
    'O-': ['O-'],
    'O+': ['O-', 'O+'],
    'A-': ['O-', 'A-'],
    'A+': ['O-', 'O+', 'A-', 'A+'],
    'B-': ['O-', 'B-'],
    'B+': ['O-', 'O+', 'B-', 'B+'],
    'AB-': ['O-', 'A-', 'B-', 'AB-'],
    'AB+': ['O-', 'O+', 'A-', 'A+', 'B-', 'B+', 'AB-', 'AB+']
};

const DEFAULT_N8N_WEBHOOK_URL = 'https://nss72-web.app.n8n.cloud/webhook/whatsapp-webhook';

const DEFAULT_WA_CONFIG = {
    webhookUrl: DEFAULT_N8N_WEBHOOK_URL,
    sendParallel: true
};

let donors = [];
let requests = [];
let campRegs = [];
let dailyDonations = [];
let postDonations = [];
let recycleBin = [];
let academicClosedDate = null;
let isDonorEligible = true;
let deferredPrompt = null;
let currentDonorAlarmReqId = null;
let currentDonorAlarmShowCompat = false;
let currentDonorAlarmEligibleOnly = false;
let swRegistration = null;

// Alarm & Armed Mode state
let audioCtx = null;
let keepAliveOsc = null;
let alarmInterval = null;
let isAlarmArmed = false;
let isAlarmRinging = false;
let activeAlarmReqId = null;
let wakeLockSentinel = null;
let sseSource = null;
let fallbackPollTimer = null;
let lastSeenAlarmTs = 0;

// Two-step confirmation state (used ONLY for donor slot accept safety)
let pendingConfirm = null;

// Safe copy registry
const copyStore = new Map();
let copySeq = 0;
function registerCopy(text, okMsg = 'Copied to clipboard!') {
    const key = 'cp_' + (++copySeq);
    copyStore.set(key, { text, okMsg });
    return key;
}
function copyByKey(key) {
    const item = copyStore.get(key);
    if (!item) return showToast('Nothing to copy.', 'warning');
    copyText(item.text, item.okMsg);
}

// Backend auto-sync state
let backendState = { online: false, provider: 'none', configured: false };

async function detectBackendServer() {
    if (location.protocol !== 'http:' && location.protocol !== 'https:') return;
    try {
        const res = await fetch('./api/health', { cache: 'no-store' });
        if (!res.ok) return;
        const info = await res.json();
        if (!info || !info.ok) return;
        backendState = {
            online: true,
            provider: info.provider || 'dry_run',
            configured: Boolean(info.configured)
        };
        await syncFromBackend();
        connectRealTimeAlarmStream();
        showToast(
            backendState.configured
                ? `Instant WhatsApp + Live Alarm connected (${backendState.provider.toUpperCase()})!`
                : 'Backend connected (DRY-RUN mode — check console for messages).',
            backendState.configured ? 'success' : 'warning'
        );
    } catch {
        backendState = { online: false, provider: 'none', configured: false };
    }
}

async function syncFromBackend() {
    if (!backendState.online) return;
    try {
        const res = await fetch('./api/state', { cache: 'no-store' });
        if (!res.ok) return;
        const st = await res.json();
        if (st.waConfig) {
            const merged = {
                webhookUrl: String(st.waConfig.webhookUrl || DEFAULT_N8N_WEBHOOK_URL).trim(),
                sendParallel: st.waConfig.sendParallel !== false
            };
            safeLocalSet(STORAGE_KEYS.waConfig, JSON.stringify(merged));
        }
        if (Array.isArray(st.donors) && st.donors.length > 0) saveList(STORAGE_KEYS.donors, st.donors);
        if (Array.isArray(st.requests) && st.requests.length > 0) saveList(STORAGE_KEYS.requests, st.requests);
        loadAllState();
        refreshAllUI();
        updateRequestMatchCount();
    } catch {}
}

function connectRealTimeAlarmStream() {
    if (!backendState.online) return;

    // 1. Primary: instant Server-Sent Events stream (<50ms delivery across all phones)
    if ('EventSource' in window) {
        try {
            if (sseSource) sseSource.close();
            sseSource = new EventSource('./api/events');
            sseSource.onmessage = (ev) => {
                if (!ev.data) return;
                try {
                    const msg = JSON.parse(ev.data);
                    handleRealtimeEvent(msg.type, msg.payload, msg.ts);
                } catch {}
            };
            sseSource.onerror = () => {
                // Browser auto-reconnects SSE; fallback poll keeps things instantaneous
            };
        } catch {}
    }

    // 2. Fallback: fast 2-second poll so locked/flaky mobile connections never miss an alarm
    if (fallbackPollTimer) clearInterval(fallbackPollTimer);
    fallbackPollTimer = setInterval(async () => {
        if (!backendState.online) return;
        try {
            const res = await fetch('./api/alarm/latest', { cache: 'no-store' });
            if (!res.ok) return;
            const data = await res.json();
            if (data && data.alarm && data.ts && data.ts > lastSeenAlarmTs) {
                lastSeenAlarmTs = data.ts;
                safeLocalSet(STORAGE_KEYS.lastAlarmTs, String(lastSeenAlarmTs));
                await syncFromBackend();
                handleIncomingBloodAlarm(data.alarm, false);
            }
        } catch {}
    }, 2000);
}

function handleRealtimeEvent(type, payload, ts) {
    if (type === 'DONORS_UPDATED') {
        syncFromBackend();
        return;
    }
    if (type === 'BLOOD_ALARM' && payload && payload.request) {
        const eventTs = Number(ts || payload.request.alarmDispatchedAt || Date.now());
        if (eventTs > lastSeenAlarmTs) {
            lastSeenAlarmTs = eventTs;
            safeLocalSet(STORAGE_KEYS.lastAlarmTs, String(lastSeenAlarmTs));
            upsertLocalRequest(payload.request);
            refreshAllUI();
            handleIncomingBloodAlarm(payload.request, Boolean(payload.includeCompatible));
        }
        return;
    }
    if (type === 'DONOR_ACCEPTED' && payload && payload.request) {
        upsertLocalRequest(payload.request);
        refreshAllUI();
        return;
    }
    if (type === 'REQUEST_FULFILLED' && payload) {
        if (payload.request) upsertLocalRequest(payload.request);
        if (activeAlarmReqId === payload.requestId) stopEmergencyAlarm();
        refreshAllUI();
        showToast(`Request ${payload.code || ''} is FULL & LOCKED.`, 'warning');
    }
}

function upsertLocalRequest(incoming) {
    const r = migrateRequest(incoming);
    loadAllState();
    const idx = requests.findIndex((x) => x.id === r.id);
    if (idx >= 0) requests[idx] = r;
    else requests.unshift(r);
    saveList(STORAGE_KEYS.requests, requests);
}

async function apiPost(path, payload) {
    if (!backendState.online) return null;
    const res = await fetch(path, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
    });
    const data = await res.json().catch(() => ({}));
    return { ok: res.ok, status: res.status, data };
}

function reportWaDispatch(results, label) {
    if (!Array.isArray(results) || !results.length) return;
    const dryCount = results.filter((r) => r.dryRun).length;
    const okCount = results.filter((r) => r.ok && !r.dryRun).length;
    const failCount = results.filter((r) => !r.ok).length;
    if (okCount > 0) showToast(`${label}: Sent to ${okCount} WhatsApp number(s)!`, 'success');
    else if (dryCount > 0) showToast(`${label}: Logged ${dryCount} msg(s) in server console (dry-run).`, 'warning');
    if (failCount > 0) showToast(`${label}: ${failCount} send(s) failed — check n8n webhook.`, 'error');
}

// Cross-tab realtime channel (instant across tabs on same device even offline)
let syncChannel = null;
try {
    if ('BroadcastChannel' in window) {
        syncChannel = new BroadcastChannel('nss_blood_app_channel');
    }
} catch {
    syncChannel = null;
}

// Safe storage wrappers
const memoryStore = new Map();
function safeLocalGet(key) {
    try { return window.localStorage.getItem(key); } catch { return memoryStore.get('L:' + key) ?? null; }
}
function safeLocalSet(key, val) {
    try { window.localStorage.setItem(key, String(val)); } catch { memoryStore.set('L:' + key, String(val)); }
}
function safeLocalRemove(key) {
    try { window.localStorage.removeItem(key); } catch { memoryStore.delete('L:' + key); }
}
function safeSessionGet(key) {
    try { return window.sessionStorage.getItem(key); } catch { return memoryStore.get('S:' + key) ?? null; }
}
function safeSessionSet(key, val) {
    try { window.sessionStorage.setItem(key, String(val)); } catch { memoryStore.set('S:' + key, String(val)); }
}
function cloneObj(obj) {
    return JSON.parse(JSON.stringify(obj));
}

// ============================================================
// Utilities
// ============================================================
function esc(val) {
    return String(val ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&#39;');
}

function cleanInput(v) {
    return String(v ?? '').trim().replace(/\s+/g, ' ');
}

function digitsOnly(v) {
    return String(v ?? '').replace(/\D/g, '');
}

function normalizeWa10(v) {
    const d = digitsOnly(v);
    if (d.length === 12 && d.startsWith('91')) return d.slice(2);
    if (d.length > 10) return d.slice(-10);
    return d;
}

function formatWaLink(num10, message) {
    const clean = normalizeWa10(num10);
    if (clean.length !== 10) return '';
    return `https://wa.me/91${clean}?text=${encodeURIComponent(message)}`;
}

function loadList(key) {
    try {
        const parsed = JSON.parse(safeLocalGet(key));
        return Array.isArray(parsed) ? parsed : [];
    } catch {
        return [];
    }
}

function saveList(key, list) {
    safeLocalSet(key, JSON.stringify(list));
}

function loadWaConfig() {
    try {
        const raw = JSON.parse(safeLocalGet(STORAGE_KEYS.waConfig));
        if (!raw || typeof raw !== 'object') return cloneObj(DEFAULT_WA_CONFIG);
        return {
            webhookUrl: String(raw.webhookUrl || DEFAULT_N8N_WEBHOOK_URL).trim(),
            sendParallel: raw.sendParallel !== false
        };
    } catch {
        return cloneObj(DEFAULT_WA_CONFIG);
    }
}

function migrateRequest(r) {
    const m = { ...r };
    if (!m.code) {
        const tail = String(m.id || Date.now()).slice(-4).toUpperCase();
        m.code = `NSS-${tail}`;
    }
    // Remove all legacy approval statuses — treat old pending/accepted as Active immediately!
    if (['Pending', 'Pending A1', 'A1 Approved - Pending A2', 'Accepted', 'Rejected'].includes(m.status)) {
        m.status = STATUS.ACTIVE;
    }
    if (!m.status) m.status = STATUS.ACTIVE;
    if (!Array.isArray(m.acceptedDonors)) m.acceptedDonors = [];
    const maxSlots = Math.max(1, parseInt(m.p_units, 10) || parseInt(m.maxSlots, 10) || 1);
    m.p_units = String(maxSlots);
    m.maxSlots = maxSlots;
    if (m.status === STATUS.ACTIVE && m.acceptedDonors.length >= maxSlots) {
        m.status = STATUS.FULFILLED;
        m.isLocked = true;
    }
    m.isLocked = Boolean(m.isLocked || m.status === STATUS.FULFILLED || m.status === STATUS.CLOSED || m.acceptedDonors.length >= maxSlots);
    return m;
}

function loadAllState() {
    donors = loadList(STORAGE_KEYS.donors);
    requests = loadList(STORAGE_KEYS.requests).map(migrateRequest);
    campRegs = loadList(STORAGE_KEYS.camp);
    dailyDonations = loadList(STORAGE_KEYS.daily);
    postDonations = loadList(STORAGE_KEYS.post);
    recycleBin = loadList(STORAGE_KEYS.bin);
    academicClosedDate = safeLocalGet(STORAGE_KEYS.acadClosed) || null;
}

function normRoll(r) {
    return String(r || '').trim().toLowerCase();
}

function parseDay(str) {
    if (!str || str === 'First Time Donor') return null;
    const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(str);
    const d = m ? new Date(+m[1], +m[2] - 1, +m[3]) : new Date(str);
    return isNaN(d) ? null : d;
}

function fmtDate(d) {
    if (!d) return '-';
    return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}

function fmtDateTime(ts) {
    if (!ts) return '-';
    const d = new Date(ts);
    return isNaN(d) ? '-' : d.toLocaleString('en-IN', { day: '2-digit', month: 'short', hour: '2-digit', minute: '2-digit' });
}

function showToast(msg, type = 'info') {
    const box = document.getElementById('toastContainer');
    if (!box) return;
    const el = document.createElement('div');
    el.className = `toast ${type}`;
    el.textContent = msg;
    box.appendChild(el);
    setTimeout(() => {
        el.style.opacity = '0';
        el.style.transition = 'opacity 0.25s ease';
        setTimeout(() => el.remove(), 260);
    }, 3600);
}

function copyText(text, okMsg = 'Copied to clipboard!') {
    if (navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(text).then(() => showToast(okMsg, 'success')).catch(() => fallbackCopy(text, okMsg));
    } else {
        fallbackCopy(text, okMsg);
    }
}

function fallbackCopy(text, okMsg) {
    const ta = document.createElement('textarea');
    ta.value = text;
    document.body.appendChild(ta);
    ta.select();
    try { document.execCommand('copy'); showToast(okMsg, 'success'); } catch { showToast('Could not copy automatically.', 'warning'); }
    ta.remove();
}

function broadcastEvent(type, payload = {}) {
    if (syncChannel) {
        try { syncChannel.postMessage({ type, payload, ts: Date.now() }); } catch {}
    }
}

// ============================================================
// Direct Parallel n8n Webhook Broadcast (browser fallback when server.py is offline)
// ============================================================
async function sendParallelBrowserWebhook(matchedDonors, req, patientMsg, eventName = 'donor_alarm_dispatch') {
    const cfg = loadWaConfig();
    const url = (cfg.webhookUrl || DEFAULT_N8N_WEBHOOK_URL).trim();
    if (!url || !matchedDonors.length) return { ok: false, count: 0 };

    const recipients = matchedDonors.map((d) => {
        const p10 = normalizeWa10(d.whatsapp || d.mobile);
        const phone = p10.length === 10 ? `91${p10}` : '';
        return {
            name: d.name,
            roll: d.roll,
            group: d.group,
            phone,
            to: phone,
            whatsapp: phone,
            e164: phone ? `+${phone}` : '',
            message: patientMsg,
            text: patientMsg,
            body: patientMsg
        };
    }).filter((r) => r.phone.length === 12);

    if (!recipients.length) return { ok: false, count: 0 };

    // Fire ALL matching donor WhatsApp webhooks simultaneously (Promise.allSettled) for next-second delivery
    const calls = recipients.map((rec) =>
        fetch(url, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                event: eventName,
                app: 'NSS_UNIT_72_BLOOD_APP',
                source: 'nss72-web-app',
                to: rec.phone,
                phone: rec.phone,
                number: rec.phone,
                whatsapp: rec.phone,
                e164: rec.e164,
                recipientName: rec.name,
                bloodGroup: rec.group,
                message: patientMsg,
                text: patientMsg,
                body: patientMsg,
                patientOnly: true,
                alarm: true,
                priority: 'EMERGENCY',
                sound: 'warning_siren',
                overrideSilent: true,
                requestId: req.id,
                requestCode: req.code,
                request: req,
                recipients,
                timestamp: new Date().toISOString()
            })
        }).then((r) => r.ok).catch(() => false)
    );

    const settled = await Promise.all(calls);
    const okCount = settled.filter(Boolean).length;
    if (okCount > 0) {
        showToast(`Instant WhatsApp alert sent to ${okCount}/${recipients.length} number(s)!`, 'success');
    } else {
        showToast('Direct browser webhook blocked (CORS/offline). Run server.py OR use 1-Click WhatsApp links below.', 'warning');
    }
    return { ok: okCount > 0, count: okCount, total: recipients.length };
}

async function testN8nWebhook() {
    const input = document.getElementById('wa_webhook_url');
    const url = cleanInput(input ? input.value : '') || loadWaConfig().webhookUrl || DEFAULT_N8N_WEBHOOK_URL;
    const testMsg = 'Patient Name: TEST\nBlood Group: O+\nUnits Required: 1\nHospital: Test Check';
    showToast('Testing n8n WhatsApp webhook...', 'info');
    if (backendState.online) {
        const r = await apiPost('./api/test-whatsapp', { to: '9000000000', message: testMsg });
        if (r && r.ok) showToast('n8n webhook test succeeded via server.py!', 'success');
        else showToast(`Test failed: ${r?.data?.error || 'Check n8n workflow is Active'}`, 'error');
        return;
    }
    try {
        const res = await fetch(url, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                event: 'test_webhook',
                app: 'NSS_UNIT_72_BLOOD_APP',
                to: '919000000000',
                phone: '919000000000',
                whatsapp: '919000000000',
                message: testMsg,
                text: testMsg,
                patientOnly: true,
                alarm: true,
                sound: 'warning_siren',
                overrideSilent: true,
                timestamp: new Date().toISOString()
            })
        });
        if (res.ok) showToast(`n8n webhook OK (HTTP ${res.status})!`, 'success');
        else showToast(`n8n responded HTTP ${res.status} — make sure workflow is Active.`, 'warning');
    } catch {
        showToast('Browser blocked n8n request (CORS). Run python server.py for instant parallel delivery.', 'warning');
    }
}

// ============================================================
// Initialization & PWA Setup
// ============================================================
window.addEventListener('DOMContentLoaded', () => {
    if (!safeLocalGet(STORAGE_KEYS.adminUser)) safeLocalSet(STORAGE_KEYS.adminUser, 'admin');
    if (!safeLocalGet(STORAGE_KEYS.adminPass)) safeLocalSet(STORAGE_KEYS.adminPass, 'nss72');
    if (!safeLocalGet(STORAGE_KEYS.acadPass)) safeLocalSet(STORAGE_KEYS.acadPass, 'nss72');

    lastSeenAlarmTs = Number(safeLocalGet(STORAGE_KEYS.lastAlarmTs) || 0);
    loadAllState();

    // Default dates to today
    const todayStr = fmtDate(new Date());
    const reqDate = document.getElementById('req_date');
    const pdDate = document.getElementById('pd_date');
    if (reqDate && !reqDate.value) reqDate.value = todayStr;
    if (pdDate && !pdDate.value) pdDate.value = todayStr;

    // Register Service Worker
    if ('serviceWorker' in navigator) {
        navigator.serviceWorker.register('./sw.js')
            .then((reg) => { swRegistration = reg; })
            .catch(() => {});
    }

    // Hide loader
    setTimeout(() => {
        const loader = document.getElementById('appLoader');
        if (loader) { loader.style.opacity = '0'; setTimeout(() => loader.style.display = 'none', 220); }
    }, 150);

    // Offline banner
    const updateNet = () => {
        const b = document.getElementById('offlineBanner');
        if (b) b.style.display = navigator.onLine ? 'none' : 'flex';
    };
    window.addEventListener('online', updateNet);
    window.addEventListener('offline', updateNet);
    updateNet();

    // Notification banner
    if ('Notification' in window && Notification.permission === 'default') {
        const pb = document.getElementById('pushBanner');
        if (pb) pb.style.display = 'flex';
    }

    // Skip welcome gate for returning session
    if (safeSessionGet('nss_entered') === '1') {
        enterBloodWeb(true);
    }

    updateAcademicStatusUI();
    refreshAllUI();
    updateRequestMatchCount();
    handleHashRoute();
    detectBackendServer();

    window.addEventListener('hashchange', handleHashRoute);
    window.addEventListener('storage', (e) => {
        if (!e.key || e.key.startsWith('nss_')) {
            loadAllState();
            refreshAllUI();
            updateRequestMatchCount();
        }
    });

    if (syncChannel) {
        syncChannel.addEventListener('message', (ev) => {
            const { type, payload, ts } = ev.data || {};
            loadAllState();
            refreshAllUI();
            if (type === 'BLOOD_ALARM' && payload && payload.requestId) {
                const req = requests.find((r) => r.id === payload.requestId);
                if (req && !req.isLocked && (!ts || ts > lastSeenAlarmTs)) {
                    lastSeenAlarmTs = ts || Date.now();
                    handleIncomingBloodAlarm(req, Boolean(payload.includeCompatible));
                }
            } else if (type === 'REQUEST_FULFILLED' && payload && payload.requestId) {
                if (activeAlarmReqId === payload.requestId) stopEmergencyAlarm();
                showToast(`Request ${payload.code || ''} is FULL & LOCKED.`, 'warning');
            }
        });
    }
});

window.addEventListener('beforeinstallprompt', (e) => {
    e.preventDefault();
    deferredPrompt = e;
    const banner = document.getElementById('installBanner');
    if (banner) banner.style.display = 'flex';
});

document.addEventListener('DOMContentLoaded', () => {
    const installBtn = document.getElementById('installAppBtn');
    if (installBtn) {
        installBtn.addEventListener('click', async () => {
            if (!deferredPrompt) return;
            deferredPrompt.prompt();
            const { outcome } = await deferredPrompt.userChoice;
            if (outcome === 'accepted') {
                document.getElementById('installBanner').style.display = 'none';
                showToast('NSS Blood App installed!', 'success');
            }
            deferredPrompt = null;
        });
    }
});

function enterBloodWeb(instant = false) {
    const welcomeEl = document.getElementById('welcomeScreen');
    const loader = document.getElementById('appLoader');
    safeSessionSet('nss_entered', '1');
    document.body.classList.remove('welcome-locked');
    if (loader) loader.style.display = 'none';
    if (!welcomeEl) return;
    welcomeEl.style.pointerEvents = 'none';
    if (instant) {
        welcomeEl.style.display = 'none';
    } else {
        welcomeEl.classList.add('welcome-exit');
        welcomeEl.style.display = 'none';
    }
    window.scrollTo(0, 0);
}

function openQuickEntryScreen(event) {
    if (event) event.preventDefault();
    enterBloodWeb(true);
    showSection('blood-req');
}

// ============================================================
// Navigation
// ============================================================
function showSection(sectionId, event) {
    if (event) event.preventDefault();
    document.querySelectorAll('.container').forEach((el) => el.classList.remove('active'));
    const target = document.getElementById(sectionId);
    if (target) target.classList.add('active');

    document.querySelectorAll('nav a, .bnav-item').forEach((a) => {
        const href = a.getAttribute('href') || '';
        const oc = a.getAttribute('onclick') || '';
        a.classList.toggle('active', href === `#${sectionId}` || oc.includes(`'${sectionId}'`));
    });

    if (sectionId === 'alerts') renderAlertsPortal();
    if (sectionId === 'blood-req') updateRequestMatchCount();
    if (sectionId === 'admin-sec' && document.getElementById('adminDashboard').style.display === 'block') loadAdminData();
    refreshAllUI();
    window.scrollTo(0, 0);
}

function handleHashRoute() {
    const raw = window.location.hash || '';
    if (!raw || raw === '#') return;
    const [route, queryStr] = raw.slice(1).split('?');
    const params = new URLSearchParams(queryStr || '');
    const validSections = ['home', 'alerts', 'donor-reg', 'blood-req', 'donate-form-sec', 'post-donation-sec', 'camp-reg', 'admin-sec'];
    if (validSections.includes(route)) {
        enterBloodWeb(true);
        showSection(route);
        if (route === 'alerts' && params.get('id')) {
            setTimeout(() => {
                const el = document.getElementById(`alert-card-${params.get('id')}`);
                if (el) el.scrollIntoView({ behavior: 'smooth', block: 'center' });
            }, 120);
        }
    }
}

// ============================================================
// Eligibility & Matching Helpers
// ============================================================
function getDonorEligibility(d) {
    const last = parseDay(d.lastDonated);
    if (!last) return { eligible: true, firstTime: true, last: null, daysSince: null, nextDate: null, daysLeft: 0 };
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    const days = Math.round((today - last) / 86400000);
    const nextDate = new Date(last.getFullYear(), last.getMonth(), last.getDate() + 90);
    return {
        eligible: days >= 90,
        firstTime: false,
        last,
        daysSince: days,
        nextDate,
        daysLeft: Math.max(0, 90 - days)
    };
}

/**
 * Finds all registered donors matching the requested blood group.
 * Defaults to EXACT blood group + ALL registered (de-duplicated by WhatsApp number)
 * so every registered WhatsApp number with the correct blood group gets the alert!
 */
function getMatchingDonorsForGroup(group, includeCompatible = false, eligibleOnly = false, excludeRolls = new Set()) {
    if (!group) return [];
    const targetGroups = includeCompatible ? (COMPATIBLE_MAP[group] || [group]) : [group];
    const seenPhones = new Set();
    const out = [];
    for (const d of donors) {
        if (!targetGroups.includes(d.group)) continue;
        if (eligibleOnly && !getDonorEligibility(d).eligible) continue;
        if (excludeRolls.has(normRoll(d.roll))) continue;
        const p10 = normalizeWa10(d.whatsapp || d.mobile);
        if (p10.length === 10 && seenPhones.has(p10)) continue;
        if (p10.length === 10) seenPhones.add(p10);
        out.push(d);
    }
    return out;
}

function getMatchingDonorsForRequest(req, includeCompatible = false, eligibleOnly = false) {
    const taken = new Set((req.acceptedDonors || []).map((a) => normRoll(a.roll)));
    return getMatchingDonorsForGroup(req.p_group, includeCompatible, eligibleOnly, taken);
}

function updateRequestMatchCount() {
    const sel = document.getElementById('p_group');
    const out = document.getElementById('reqMatchPreview');
    if (!sel || !out) return;
    const g = sel.value;
    if (!g) {
        out.innerHTML = `<i class="fa-brands fa-whatsapp"></i> Select blood group to preview exact matching WhatsApp recipients.`;
        out.classList.remove('has-match');
        return;
    }
    const exact = getMatchingDonorsForGroup(g, false, false);
    const eligCount = exact.filter((d) => getDonorEligibility(d).eligible).length;
    if (exact.length > 0) {
        out.innerHTML = `<i class="fa-brands fa-whatsapp"></i> <strong>${exact.length}</strong> registered <strong>${esc(g)}</strong> WhatsApp number(s) (${eligCount} eligible) will get ONLY patient details instantly!`;
        out.classList.add('has-match');
    } else {
        out.innerHTML = `<i class="fa-solid fa-circle-info"></i> 0 registered <strong>${esc(g)}</strong> donors right now. Add donors in Donor Register.`;
        out.classList.remove('has-match');
    }
}

function calculateEligibility() {
    const lastDateVal = document.getElementById('d_last_date').value;
    const msgEl = document.getElementById('eligibilityMsg');
    const submitBtn = document.getElementById('donorSubmitBtn');
    if (!lastDateVal) {
        msgEl.textContent = 'First Time Donor — Eligible immediately.';
        msgEl.style.color = '#166534';
        isDonorEligible = true;
        submitBtn.disabled = false;
        return 'First Time Donor';
    }
    const lastDate = parseDay(lastDateVal);
    const today = new Date(); today.setHours(0, 0, 0, 0);
    const diffDays = Math.round((today - lastDate) / 86400000);
    const eligibleDate = new Date(lastDate.getFullYear(), lastDate.getMonth(), lastDate.getDate() + 90);
    if (diffDays < 0) {
        msgEl.textContent = 'Last donation date cannot be in the future.';
        msgEl.style.color = '#dc2626';
        isDonorEligible = false;
        submitBtn.disabled = true;
    } else if (diffDays < 90) {
        msgEl.textContent = `Cooldown: ${90 - diffDays} day(s) left (Next eligible: ${fmtDate(eligibleDate)}). Profile will still be saved.`;
        msgEl.style.color = '#b45309';
        isDonorEligible = true;
        submitBtn.disabled = false;
    } else {
        msgEl.textContent = '90 days gap completed — Eligible to donate & receive alerts now!';
        msgEl.style.color = '#166534';
        isDonorEligible = true;
        submitBtn.disabled = false;
    }
    return fmtDate(eligibleDate);
}

// ============================================================
// PATIENT-DETAILS-ONLY MESSAGE BUILDER (Zero clutter!)
// ============================================================
function buildPatientOnlyMessage(req) {
    const lines = [
        `Patient Name: ${req.p_name || '-'}`,
        `Age: ${req.p_age || '-'}`,
        `Blood Group: ${req.p_group || '-'}`,
        `Units Required: ${req.maxSlots || req.p_units || 1}`
    ];
    if (cleanInput(req.p_reason)) lines.push(`Reason: ${req.p_reason}`);
    const hosp = [cleanInput(req.h_name), cleanInput(req.h_address)].filter(Boolean).join(', ');
    if (hosp) lines.push(`Hospital: ${hosp}`);
    if (cleanInput(req.date)) lines.push(`Date: ${req.date}`);
    const contact = cleanInput(req.r_mobile || req.r_whatsapp);
    const rname = cleanInput(req.r_name);
    if (rname || contact) {
        lines.push(rname && contact ? `Contact: ${rname} (${contact})` : `Contact: ${rname || contact}`);
    }
    return lines.join('\n');
}

// ============================================================
// HIGH-POWER WARNING SIREN ALARM ENGINE (Media Audio Stream)
// ============================================================
function ensureAudioContext() {
    if (!audioCtx) {
        const AC = window.AudioContext || window.webkitAudioContext;
        if (AC) audioCtx = new AC();
    }
    if (audioCtx && audioCtx.state === 'suspended') {
        audioCtx.resume().catch(() => {});
    }
    return audioCtx;
}

/**
 * Unlocks AudioContext on mobile browsers, keeps a silent Media-stream oscillator alive
 * so incoming SSE alarms play immediately even when phone ringer is set to silent/vibrate,
 * requests Notification permission, and keeps screen awake if supported.
 */
async function armAlarmMode(silentConfirm = false) {
    const ctx = ensureAudioContext();
    if (ctx && !keepAliveOsc) {
        try {
            const osc = ctx.createOscillator();
            const g = ctx.createGain();
            g.gain.value = 0.00001; // virtually silent keep-alive
            osc.connect(g);
            g.connect(ctx.destination);
            osc.start();
            keepAliveOsc = osc;
        } catch {}
    }

    isAlarmArmed = true;
    updateAlarmButtonsUI();

    if ('Notification' in window && Notification.permission === 'default') {
        try {
            const p = await Notification.requestPermission();
            const pb = document.getElementById('pushBanner');
            if (pb) pb.style.display = 'none';
            if (p === 'granted' && !silentConfirm) {
                showToast('Warning Alarm + Notifications Armed! Keep Media volume up.', 'success');
            }
        } catch {}
    } else if (!silentConfirm) {
        const pb = document.getElementById('pushBanner');
        if (pb) pb.style.display = 'none';
        showToast('Warning Alarm ARMED on this phone! (Plays via Media channel even on silent ringer)', 'success');
    }

    // Request Screen Wake Lock so donor phone stays ready
    if ('wakeLock' in navigator && !wakeLockSentinel) {
        try {
            wakeLockSentinel = await navigator.wakeLock.request('screen');
            wakeLockSentinel.addEventListener('release', () => { wakeLockSentinel = null; });
        } catch {}
    }
}

function updateAlarmButtonsUI() {
    const hBtn = document.getElementById('headerAlarmBtn');
    const hTxt = document.getElementById('headerAlarmText');
    if (hBtn && hTxt) {
        if (isAlarmRinging) {
            hBtn.classList.add('active');
            hTxt.textContent = 'MUTE ALARM';
        } else if (isAlarmArmed) {
            hBtn.classList.add('armed');
            hBtn.classList.remove('active');
            hTxt.textContent = 'Alarm Armed';
        } else {
            hBtn.classList.remove('active', 'armed');
            hTxt.textContent = 'Arm Alarm';
        }
    }

    const wBtn = document.getElementById('welcomeArmAlarmBtn');
    const wTxt = document.getElementById('welcomeArmAlarmText');
    if (wBtn && wTxt) {
        if (isAlarmArmed) {
            wBtn.classList.add('armed');
            wTxt.textContent = 'Alarm Armed ✓';
        } else {
            wBtn.classList.remove('armed');
            wTxt.textContent = 'Enable Alarm Sound';
        }
    }
}

function playWarningSirenBurst() {
    const ctx = ensureAudioContext();
    if (!ctx) return;
    const now = ctx.currentTime;

    // Dual sweeping emergency warning siren (very piercing & loud on Media channel)
    const freqs = [
        { start: 680, end: 1420, dur: 0.42 },
        { start: 1420, end: 680, dur: 0.42 }
    ];

    freqs.forEach((seg, idx) => {
        const t0 = now + idx * 0.42;
        const t1 = t0 + seg.dur;

        // Sawtooth main siren
        const osc1 = ctx.createOscillator();
        const g1 = ctx.createGain();
        osc1.type = 'sawtooth';
        osc1.frequency.setValueAtTime(seg.start, t0);
        osc1.frequency.linearRampToValueAtTime(seg.end, t1);
        g1.gain.setValueAtTime(0.001, t0);
        g1.gain.linearRampToValueAtTime(0.32, t0 + 0.03);
        g1.gain.setValueAtTime(0.32, t1 - 0.04);
        g1.gain.exponentialRampToValueAtTime(0.001, t1);
        osc1.connect(g1);
        g1.connect(ctx.destination);
        osc1.start(t0);
        osc1.stop(t1 + 0.01);

        // Square harmonic buzzer layer for unmistakable warning tone
        const osc2 = ctx.createOscillator();
        const g2 = ctx.createGain();
        osc2.type = 'square';
        osc2.frequency.setValueAtTime(seg.start * 0.5, t0);
        osc2.frequency.linearRampToValueAtTime(seg.end * 0.5, t1);
        g2.gain.setValueAtTime(0.001, t0);
        g2.gain.linearRampToValueAtTime(0.14, t0 + 0.03);
        g2.gain.exponentialRampToValueAtTime(0.001, t1);
        osc2.connect(g2);
        g2.connect(ctx.destination);
        osc2.start(t0);
        osc2.stop(t1 + 0.01);
    });
}

function startEmergencyAlarm(title, body, requestId = null) {
    activeAlarmReqId = requestId;
    isAlarmRinging = true;

    const overlay = document.getElementById('alarmOverlay');
    document.getElementById('alarmOverlayTitle').textContent = title;
    document.getElementById('alarmOverlayBody').textContent = body;
    overlay.style.display = 'flex';

    updateAlarmButtonsUI();

    playWarningSirenBurst();
    if (alarmInterval) clearInterval(alarmInterval);
    alarmInterval = setInterval(() => {
        if (!isAlarmRinging) return;
        playWarningSirenBurst();
        if (navigator.vibrate) navigator.vibrate([500, 150, 500, 150, 700]);
    }, 950);

    if (navigator.vibrate) navigator.vibrate([800, 200, 800, 200, 1000]);
}

function stopEmergencyAlarm() {
    isAlarmRinging = false;
    if (alarmInterval) { clearInterval(alarmInterval); alarmInterval = null; }
    const overlay = document.getElementById('alarmOverlay');
    if (overlay) overlay.style.display = 'none';
    updateAlarmButtonsUI();
    if (navigator.vibrate) navigator.vibrate(0);
}

function stopAndOpenAlarmAlert() {
    const reqId = activeAlarmReqId;
    stopEmergencyAlarm();
    const dispatchModal = document.getElementById('donorAlarmModal');
    if (dispatchModal && dispatchModal.style.display === 'flex' && reqId) {
        renderDonorAlarmModal();
        return;
    }
    enterBloodWeb(true);
    showSection('alerts');
    if (reqId) {
        setTimeout(() => {
            const card = document.getElementById(`alert-card-${reqId}`);
            if (card) card.scrollIntoView({ behavior: 'smooth', block: 'center' });
        }, 120);
    }
}

function toggleHeaderAlarmTest() {
    if (isAlarmRinging) {
        stopEmergencyAlarm();
        showToast('Alarm muted.', 'info');
    } else if (!isAlarmArmed) {
        armAlarmMode();
        testEmergencyAlarm();
    } else {
        testEmergencyAlarm();
    }
}

function testEmergencyAlarm() {
    ensureAudioContext();
    const body = 'Emergency warning siren & vibration active!\nPlays on Android Media channel even when ringer is silent (keep Media volume up).';
    triggerOsNotification('WARNING ALARM TEST — NSS Unit 72', body, null);
    startEmergencyAlarm('Warning Alarm Active', body, null);
}

function triggerOsNotification(title, body, requestId = null) {
    const targetUrl = requestId ? `./index.html#alerts?id=${encodeURIComponent(requestId)}` : './index.html#alerts';
    if (swRegistration && swRegistration.active && 'Notification' in window && Notification.permission === 'granted') {
        swRegistration.active.postMessage({
            type: 'SHOW_ALARM_NOTIFICATION',
            title,
            body,
            requestId,
            tag: requestId ? `blood-${requestId}` : `blood-test-${Date.now()}`,
            url: targetUrl
        });
        return;
    }
    if ('Notification' in window && Notification.permission === 'granted') {
        try {
            const n = new Notification(title, {
                body,
                icon: './icons/icon-192.png',
                requireInteraction: true,
                silent: false,
                vibrate: [800, 200, 800, 200, 1000]
            });
            n.onclick = () => { window.focus(); enterBloodWeb(true); showSection('alerts'); n.close(); };
        } catch {}
    }
}

function handleIncomingBloodAlarm(req, includeCompatible = false) {
    if (!req || req.isLocked || req.status === STATUS.FULFILLED || req.status === STATUS.CLOSED) return;
    const myDonor = getActiveDonor();
    if (myDonor) {
        const groups = includeCompatible ? (COMPATIBLE_MAP[req.p_group] || [req.p_group]) : [req.p_group];
        if (!groups.includes(myDonor.group)) {
            showToast(`New ${req.p_group} alert (does not match your group ${myDonor.group}).`, 'info');
            return;
        }
    }
    const patientMsg = buildPatientOnlyMessage(req);
    const title = `URGENT ${req.p_group} BLOOD NEEDED`;
    triggerOsNotification(title, patientMsg, req.id);
    startEmergencyAlarm(title, patientMsg, req.id);
}

// ============================================================
// Instant Request Creation & 1-Click Broadcast (NO APPROVAL!)
// ============================================================
function createAndBroadcastRequest(reqData, openModal = true) {
    const now = Date.now();
    const units = Math.max(1, parseInt(reqData.p_units, 10) || 1);
    const req = {
        id: 'r_' + now,
        code: 'NSS-' + String(now).slice(-4).toUpperCase(),
        createdAt: now,
        alarmDispatchedAt: now,
        date: reqData.date || fmtDate(new Date()),
        p_name: cleanInput(reqData.p_name),
        p_age: String(reqData.p_age || '').trim(),
        p_group: reqData.p_group,
        p_units: String(units),
        maxSlots: units,
        p_reason: cleanInput(reqData.p_reason || 'Emergency'),
        h_name: cleanInput(reqData.h_name),
        h_address: cleanInput(reqData.h_address || ''),
        r_name: cleanInput(reqData.r_name),
        r_relation: cleanInput(reqData.r_relation || ''),
        r_mobile: normalizeWa10(reqData.r_mobile),
        r_whatsapp: normalizeWa10(reqData.r_whatsapp || reqData.r_mobile),
        r_email: cleanInput(reqData.r_email || ''),
        r_work: cleanInput(reqData.r_work || ''),
        status: STATUS.ACTIVE,
        acceptedDonors: [],
        isLocked: false
    };

    loadAllState();
    requests.unshift(req);
    saveList(STORAGE_KEYS.requests, requests);
    lastSeenAlarmTs = now;
    safeLocalSet(STORAGE_KEYS.lastAlarmTs, String(lastSeenAlarmTs));

    const patientMsg = buildPatientOnlyMessage(req);
    const matched = getMatchingDonorsForRequest(req, false, false);

    // 1. Unlock audio from user click gesture so alarm sounds right away!
    ensureAudioContext();

    // 2. Broadcast to all open tabs on this device instantly
    broadcastEvent('BLOOD_ALARM', { requestId: req.id, includeCompatible: false });

    // 3. Fire to server.py (SSE push to all phones in <50ms + parallel n8n WhatsApp send in ~1s)
    if (backendState.online) {
        apiPost('./api/requests', { ...req, includeCompatible: false, eligibleOnly: false }).then((res) => {
            if (res && res.ok && res.data && Array.isArray(res.data.whatsapp)) {
                reportWaDispatch(res.data.whatsapp, `Broadcast (${res.data.matchedCount})`);
            }
        }).catch(() => {});
    } else {
        // Offline / static hosting fallback: parallel webhook calls directly from browser
        if (matched.length > 0) {
            sendParallelBrowserWebhook(matched, req, patientMsg, 'donor_alarm_dispatch');
        }
    }

    refreshAllUI();
    showToast(`ALERT SENT! ${matched.length} matching ${req.p_group} number(s) + live warning alarm triggered!`, 'success');

    // Ring warning alarm immediately on trigger device as confirmation (user can mute in 1 tap)
    triggerOsNotification(`URGENT ${req.p_group} BLOOD NEEDED`, patientMsg, req.id);
    startEmergencyAlarm(`URGENT ${req.p_group} BLOOD NEEDED`, patientMsg, req.id);

    if (openModal) {
        enterBloodWeb(true);
        openDonorAlarmModal(req.id);
    }
    return req;
}

function validateAndRun(e, fn) {
    e.preventDefault();
    const form = e.target;
    if (!form.checkValidity()) { form.reportValidity(); return; }
    fn();
}

// Submit from Request Blood tab (zero approval, instant!)
function submitRequest(e) {
    validateAndRun(e, () => {
        const reqData = {
            date: document.getElementById('req_date').value,
            p_name: document.getElementById('p_name').value,
            p_age: document.getElementById('p_age').value,
            p_group: document.getElementById('p_group').value,
            p_units: document.getElementById('p_units').value,
            p_reason: document.getElementById('p_reason').value,
            h_name: document.getElementById('h_name').value,
            h_address: document.getElementById('h_address').value,
            r_name: document.getElementById('r_name').value,
            r_relation: document.getElementById('r_relation').value,
            r_mobile: document.getElementById('r_mobile').value,
            r_whatsapp: document.getElementById('r_whatsapp').value,
            r_email: document.getElementById('r_email').value,
            r_work: document.getElementById('r_work').value
        };
        createAndBroadcastRequest(reqData, true);
        document.getElementById('requestForm').reset();
        document.getElementById('req_date').value = fmtDate(new Date());
        updateRequestMatchCount();
    });
}

function registerDonor(e) {
    validateAndRun(e, () => {
        const donor = {
            id: 'd_' + Date.now(),
            name: cleanInput(document.getElementById('d_name').value),
            age: document.getElementById('d_age').value,
            roll: cleanInput(document.getElementById('d_roll').value),
            year: document.getElementById('d_year').value,
            semester: document.getElementById('d_semester').value,
            shift: document.getElementById('d_shift').value,
            group: document.getElementById('d_group').value,
            mobile: normalizeWa10(document.getElementById('d_mobile').value),
            whatsapp: normalizeWa10(document.getElementById('d_whatsapp').value),
            email: cleanInput(document.getElementById('d_email').value),
            lastDonated: document.getElementById('d_last_date').value || 'First Time Donor'
        };
        loadAllState();
        if (donors.some((d) => normRoll(d.roll) === normRoll(donor.roll))) {
            showToast('Roll No already registered!', 'error');
            return;
        }
        donors.push(donor);
        saveList(STORAGE_KEYS.donors, donors);
        safeLocalSet(STORAGE_KEYS.myDonorRoll, donor.roll);
        apiPost('./api/donors', donor).catch(() => {});
        broadcastEvent('DONORS_UPDATED');
        document.getElementById('donorForm').reset();
        document.getElementById('eligibilityMsg').textContent = '';
        refreshAllUI();
        updateRequestMatchCount();
        showToast(`Registered ${donor.name} (${donor.group})!`, 'success');
        openWaModal();
    });
}

function submitDailyDonation(e) {
    validateAndRun(e, () => {
        loadAllState();
        dailyDonations.push({
            id: 'dd_' + Date.now(),
            name: cleanInput(document.getElementById('df_name').value),
            roll: cleanInput(document.getElementById('df_roll').value),
            year: document.getElementById('df_year').value,
            semester: document.getElementById('df_semester').value,
            shift: document.getElementById('df_shift').value,
            group: document.getElementById('df_group').value,
            mobile: normalizeWa10(document.getElementById('df_mobile').value),
            whatsapp: normalizeWa10(document.getElementById('df_whatsapp').value),
            age: document.getElementById('df_age').value,
            createdAt: Date.now()
        });
        saveList(STORAGE_KEYS.daily, dailyDonations);
        document.getElementById('dailyDonateForm').reset();
        refreshAllUI();
        showToast('Daily donation recorded!', 'success');
        openWaModal();
    });
}

function submitPostDonation(e) {
    validateAndRun(e, () => {
        loadAllState();
        const roll = cleanInput(document.getElementById('pd_roll').value);
        const date = document.getElementById('pd_date').value;
        postDonations.push({
            id: 'pd_' + Date.now(),
            name: cleanInput(document.getElementById('pd_name').value),
            roll,
            hospital: cleanInput(document.getElementById('pd_hospital').value),
            date,
            group: document.getElementById('pd_group').value
        });
        saveList(STORAGE_KEYS.post, postDonations);

        let updated = false;
        donors = donors.map((d) => {
            if (normRoll(d.roll) === normRoll(roll)) {
                updated = true;
                return { ...d, lastDonated: date };
            }
            return d;
        });
        if (updated) saveList(STORAGE_KEYS.donors, donors);

        document.getElementById('postDonationForm').reset();
        document.getElementById('pd_date').value = fmtDate(new Date());
        broadcastEvent('DONORS_UPDATED');
        refreshAllUI();
        showToast(updated ? 'Post-donation saved & 90-day eligibility updated!' : 'Post-donation saved!', 'success');
    });
}

function submitCamp(e) {
    validateAndRun(e, () => {
        loadAllState();
        campRegs.push({
            id: 'c_' + Date.now(),
            name: cleanInput(document.getElementById('c_name').value),
            roll: cleanInput(document.getElementById('c_roll').value),
            dept: cleanInput(document.getElementById('c_dept').value),
            year: document.getElementById('c_year').value,
            semester: document.getElementById('c_semester').value,
            partv: document.getElementById('c_partv').value,
            group: document.getElementById('c_group').value,
            mobile: normalizeWa10(document.getElementById('c_mobile').value),
            whatsapp: normalizeWa10(document.getElementById('c_whatsapp').value)
        });
        saveList(STORAGE_KEYS.camp, campRegs);
        document.getElementById('campForm').reset();
        refreshAllUI();
        showToast('Blood camp registration saved!', 'success');
        openWaModal();
    });
}

// ============================================================
// 1-Click Patient-Details WhatsApp Broadcast & Alarm Modal
// ============================================================
function openDonorAlarmModal(reqId) {
    currentDonorAlarmReqId = reqId;
    currentDonorAlarmShowCompat = false;
    currentDonorAlarmEligibleOnly = false;
    renderDonorAlarmModal();
    document.getElementById('donorAlarmModal').style.display = 'flex';
}

function toggleDonorAlarmCompat() {
    currentDonorAlarmShowCompat = !currentDonorAlarmShowCompat;
    renderDonorAlarmModal();
}

function toggleDonorAlarmEligibleOnly() {
    currentDonorAlarmEligibleOnly = !currentDonorAlarmEligibleOnly;
    renderDonorAlarmModal();
}

function renderDonorAlarmModal() {
    loadAllState();
    const req = requests.find((r) => r.id === currentDonorAlarmReqId);
    if (!req) return;
    const body = document.getElementById('donorAlarmModalBody');
    const matched = getMatchingDonorsForRequest(req, currentDonorAlarmShowCompat, currentDonorAlarmEligibleOnly);
    const allNums = matched.map((d) => `91${normalizeWa10(d.whatsapp || d.mobile)}`).filter((n) => n.length === 12).join(', ');
    const remaining = Math.max(0, req.maxSlots - req.acceptedDonors.length);
    const patientMsg = buildPatientOnlyMessage(req);
    const msgKey = registerCopy(patientMsg, 'Patient details message copied!');
    const numsKey = registerCopy(allNums, `Copied ${matched.length} WhatsApp number(s)!`);

    const rowsHtml = matched.length ? matched.map((d) => {
        const elig = getDonorEligibility(d);
        const p10 = normalizeWa10(d.whatsapp || d.mobile);
        const waHref = formatWaLink(p10, patientMsg);
        return `
            <div class="donor-alarm-row">
                <div>
                    <strong>${esc(d.name)}</strong> (${esc(d.group)})
                    <span class="meta-sub">+91 ${esc(p10)} • ${elig.eligible ? '<span style="color:#166534;font-weight:700;">Eligible</span>' : `<span style="color:#b45309;font-weight:700;">Cooldown (${elig.daysLeft}d)</span>`}</span>
                </div>
                <div style="display:flex; gap:5px;">
                    ${waHref ? `<a href="${esc(waHref)}" target="_blank" rel="noopener" class="btn-wa"><i class="fa-brands fa-whatsapp"></i> Send WA</a>` : ''}
                    <button type="button" class="btn-match" onclick="copyByKey('${msgKey}')">Copy</button>
                </div>
            </div>
        `;
    }).join('') : `<div class="info-note">No registered ${currentDonorAlarmShowCompat ? 'compatible' : `exact ${esc(req.p_group)}`} donors found${currentDonorAlarmEligibleOnly ? ' (eligible only filter is ON)' : ''}.</div>`;

    const statusStrip = req.isLocked
        ? `<div class="confirm-step2-warn" style="background:var(--success-bg); border-color:#86efac; color:#166534;"><i class="fa-solid fa-lock"></i> CLOSED / FULL (${req.acceptedDonors.length}/${req.maxSlots} slots filled)</div>`
        : `<div class="info-note" style="display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px;">
                <div><strong>${esc(req.code)}</strong> • Group: <strong>${esc(req.p_group)}</strong> • Open Slots: <strong>${remaining}/${req.maxSlots}</strong></div>
                <div style="display:flex; gap:6px; flex-wrap:wrap;">
                    <button type="button" class="btn btn-sm ${currentDonorAlarmShowCompat ? 'btn-gold' : 'btn-outline-light'}" onclick="toggleDonorAlarmCompat()">
                        ${currentDonorAlarmShowCompat ? 'Compatible ON' : 'Exact Group Only'}
                    </button>
                    <button type="button" class="btn btn-sm ${currentDonorAlarmEligibleOnly ? 'btn-gold' : 'btn-outline-light'}" onclick="toggleDonorAlarmEligibleOnly()">
                        ${currentDonorAlarmEligibleOnly ? 'Eligible Only' : 'All Registered'}
                    </button>
                </div>
           </div>`;

    body.innerHTML = `
        ${statusStrip}
        <div style="font-size:0.78rem; font-weight:800; color:var(--mandi-navy); margin-top:0.5rem;">Generated Message (Patient Details ONLY):</div>
        <div class="wa-preview-box">${esc(patientMsg)}</div>
        <div style="display:flex; gap:8px; flex-wrap:wrap; margin:0.7rem 0;">
            <button type="button" class="btn btn-danger-solid" style="flex:2;" onclick="broadcastToAllMatched('${esc(req.id)}')">
                <i class="fa-solid fa-bolt"></i> 1-Click Send WA + Ring Alarm (${matched.length})
            </button>
            <button type="button" class="btn btn-success-solid btn-sm" onclick="copyByKey('${msgKey}')"><i class="fa-solid fa-copy"></i> Copy Msg</button>
            <button type="button" class="btn btn-outline-light btn-sm" onclick="copyByKey('${numsKey}')"><i class="fa-solid fa-list"></i> Copy Numbers</button>
        </div>
        <div style="font-size:0.78rem; font-weight:800; color:var(--mandi-navy);">Matching ${currentDonorAlarmShowCompat ? 'Compatible' : 'Exact ' + esc(req.p_group)} WhatsApp Numbers (${matched.length}):</div>
        <div class="donor-alarm-list">${rowsHtml}</div>
        <div style="display:flex; gap:8px; justify-content:flex-end; margin-top:0.6rem;">
            ${!req.isLocked ? `<button type="button" class="btn btn-outline-light btn-sm" onclick="closeBloodRequest('${esc(req.id)}')"><i class="fa-solid fa-lock"></i> Mark Request Closed</button>` : ''}
            <button type="button" class="btn btn-gold btn-sm" onclick="closeDonorAlarmModal()">Done</button>
        </div>
    `;
}

function broadcastToAllMatched(reqId) {
    loadAllState();
    const req = requests.find((r) => r.id === reqId);
    if (!req) return;
    req.alarmDispatchedAt = Date.now();
    saveList(STORAGE_KEYS.requests, requests);
    lastSeenAlarmTs = req.alarmDispatchedAt;
    safeLocalSet(STORAGE_KEYS.lastAlarmTs, String(lastSeenAlarmTs));

    const matched = getMatchingDonorsForRequest(req, currentDonorAlarmShowCompat, currentDonorAlarmEligibleOnly);
    const patientMsg = buildPatientOnlyMessage(req);

    ensureAudioContext();
    broadcastEvent('BLOOD_ALARM', { requestId: req.id, includeCompatible: currentDonorAlarmShowCompat });

    if (backendState.online) {
        apiPost(`./api/requests/${encodeURIComponent(req.id)}/dispatch-alarm`, {
            includeCompatible: currentDonorAlarmShowCompat,
            eligibleOnly: currentDonorAlarmEligibleOnly
        }).then((res) => {
            if (res && res.ok && res.data && Array.isArray(res.data.whatsapp)) {
                reportWaDispatch(res.data.whatsapp, `Resent (${res.data.matchedCount})`);
            }
        }).catch(() => {});
    } else if (matched.length > 0) {
        sendParallelBrowserWebhook(matched, req, patientMsg, 'donor_alarm_resend');
    } else {
        showToast('No matching registered WhatsApp numbers found — alarm still rung on connected phones.', 'warning');
    }

    triggerOsNotification(`URGENT ${req.p_group} BLOOD NEEDED`, patientMsg, req.id);
    startEmergencyAlarm(`URGENT ${req.p_group} BLOOD NEEDED`, patientMsg, req.id);
}

function closeBloodRequest(reqId) {
    loadAllState();
    const req = requests.find((r) => r.id === reqId);
    if (!req) return;
    req.status = STATUS.CLOSED;
    req.isLocked = true;
    saveList(STORAGE_KEYS.requests, requests);
    if (backendState.online) {
        apiPost(`./api/requests/${encodeURIComponent(req.id)}/close`, {}).catch(() => {});
    }
    if (activeAlarmReqId === req.id) stopEmergencyAlarm();
    broadcastEvent('REQUEST_FULFILLED', { requestId: req.id, code: req.code });
    refreshAllUI();
    renderDonorAlarmModal();
    showToast(`Request ${req.code} closed & locked.`, 'info');
}

function closeDonorAlarmModal() {
    document.getElementById('donorAlarmModal').style.display = 'none';
}

// ============================================================
// Donor Acceptance with Strict Slot Lock
// ============================================================
function getActiveDonor() {
    const roll = safeLocalGet(STORAGE_KEYS.myDonorRoll) || '';
    if (!roll) return null;
    return donors.find((d) => normRoll(d.roll) === normRoll(roll)) || null;
}

function setActiveDonorByRoll() {
    const roll = cleanInput(document.getElementById('myDonorRollInput').value);
    if (!roll) return showToast('Enter your registered Roll No.', 'warning');
    loadAllState();
    const found = donors.find((d) => normRoll(d.roll) === normRoll(roll));
    if (!found) return showToast('Roll No not found! Please register as a Donor first.', 'error');
    safeLocalSet(STORAGE_KEYS.myDonorRoll, found.roll);
    document.getElementById('myDonorRollInput').value = '';
    armAlarmMode(true);
    refreshAllUI();
    showToast(`Signed in as ${found.name} (${found.group}) — Alarm armed!`, 'success');
}

function clearActiveDonor() {
    safeLocalRemove(STORAGE_KEYS.myDonorRoll);
    refreshAllUI();
}

function openTwoStepConfirm(opts) {
    pendingConfirm = { step: 1, ...opts };
    renderTwoStepConfirm();
    document.getElementById('twoStepConfirmModal').style.display = 'flex';
}

function renderTwoStepConfirm() {
    if (!pendingConfirm) return;
    const card = document.getElementById('confirmModalCard');
    const pill1 = document.getElementById('confirmPill1');
    const pill2 = document.getElementById('confirmPill2');
    const title = document.getElementById('confirmTitle');
    const subtitle = document.getElementById('confirmSubtitle');
    const summary = document.getElementById('confirmSummary');
    const step2Area = document.getElementById('confirmStep2Area');
    const check = document.getElementById('confirmStep2Check');
    const checkText = document.getElementById('confirmStep2CheckText');
    const btn = document.getElementById('confirmProceedBtn');

    summary.textContent = pendingConfirm.summary;

    if (pendingConfirm.step === 1) {
        card.classList.remove('step-2');
        pill1.className = 'confirm-step-pill active-1';
        pill2.className = 'confirm-step-pill';
        title.textContent = `${pendingConfirm.title} (1/2)`;
        subtitle.textContent = pendingConfirm.subtitle || 'Review patient details before confirming.';
        step2Area.style.display = 'none';
        check.checked = false;
        btn.className = 'btn btn-gold';
        btn.style.flex = '2';
        btn.textContent = 'Continue → Confirm (2/2)';
        btn.onclick = () => { pendingConfirm.step = 2; renderTwoStepConfirm(); };
    } else {
        card.classList.add('step-2');
        pill1.className = 'confirm-step-pill done';
        pill2.className = 'confirm-step-pill active-2';
        title.textContent = `FINAL CONFIRM — ${pendingConfirm.title}`;
        subtitle.textContent = 'Tick the checkbox below to lock your donation slot.';
        step2Area.style.display = 'block';
        checkText.textContent = pendingConfirm.step2CheckText || 'I confirm I am ready to donate.';
        check.checked = false;
        btn.className = 'btn btn-danger-solid';
        btn.style.flex = '2';
        btn.textContent = pendingConfirm.confirmBtnText || 'CONFIRM & LOCK SLOT';
        btn.onclick = () => {
            if (!check.checked) return showToast('Please tick the confirmation checkbox first.', 'warning');
            const cb = pendingConfirm.onFinalAccept;
            cancelTwoStepConfirm();
            if (typeof cb === 'function') cb();
        };
    }
}

function cancelTwoStepConfirm() {
    pendingConfirm = null;
    document.getElementById('twoStepConfirmModal').style.display = 'none';
    const check = document.getElementById('confirmStep2Check');
    if (check) check.checked = false;
}

function requestDonorAccept(reqId) {
    loadAllState();
    const req = requests.find((r) => r.id === reqId);
    if (!req) return showToast('Request not found.', 'error');

    const donor = getActiveDonor();
    if (!donor) {
        showToast('Identify yourself with your Roll No first!', 'warning');
        const input = document.getElementById('myDonorRollInput');
        if (input) input.focus();
        return;
    }

    if (req.isLocked || req.status !== STATUS.ACTIVE || req.acceptedDonors.length >= req.maxSlots) {
        return showToast(`FULL — ${req.acceptedDonors.length}/${req.maxSlots} donors already accepted.`, 'error');
    }
    if (req.acceptedDonors.some((a) => normRoll(a.roll) === normRoll(donor.roll))) {
        return showToast('You have already accepted this request!', 'warning');
    }

    const elig = getDonorEligibility(donor);
    if (!elig.eligible) {
        return showToast(`Cooldown active — ${elig.daysLeft} day(s) remaining.`, 'error');
    }

    const isCompat = (COMPATIBLE_MAP[req.p_group] || [req.p_group]).includes(donor.group);
    if (!isCompat) {
        return showToast(`Blood group mismatch: Needs ${req.p_group}, yours is ${donor.group}.`, 'error');
    }

    const nextSlot = req.acceptedDonors.length + 1;
    openTwoStepConfirm({
        title: `Accept Slot ${nextSlot}/${req.maxSlots}`,
        subtitle: `Locking slot for ${req.p_name} (${req.p_group}).`,
        summary: buildPatientOnlyMessage(req) + `\n\nDonor: ${donor.name} (${donor.roll}) — ${donor.group}`,
        step2CheckText: `I (${donor.name}) confirm I am healthy and committed to donate (Slot ${nextSlot}/${req.maxSlots}).`,
        confirmBtnText: `YES, LOCK SLOT ${nextSlot}/${req.maxSlots}`,
        onFinalAccept: () => {
            loadAllState();
            const fresh = requests.find((r) => r.id === reqId);
            if (!fresh || fresh.isLocked || fresh.acceptedDonors.length >= fresh.maxSlots) {
                refreshAllUI();
                return showToast('Sorry! Slots just filled.', 'error');
            }
            fresh.acceptedDonors.push({
                donorId: donor.id,
                name: donor.name,
                roll: donor.roll,
                group: donor.group,
                whatsapp: donor.whatsapp,
                mobile: donor.mobile,
                slotNumber: fresh.acceptedDonors.length + 1,
                acceptedAt: Date.now()
            });
            const justFull = fresh.acceptedDonors.length >= fresh.maxSlots;
            if (justFull) {
                fresh.status = STATUS.FULFILLED;
                fresh.isLocked = true;
                fresh.fulfilledAt = Date.now();
            }
            saveList(STORAGE_KEYS.requests, requests);
            if (backendState.online) {
                apiPost(`./api/requests/${encodeURIComponent(fresh.id)}/donor-accept`, { roll: donor.roll }).then((res) => {
                    if (res && !res.ok && res.data && res.data.error) {
                        showToast(res.data.error, 'error');
                        syncFromBackend();
                    }
                }).catch(() => {});
            }
            if (activeAlarmReqId === fresh.id) stopEmergencyAlarm();
            if (justFull) {
                broadcastEvent('REQUEST_FULFILLED', { requestId: fresh.id, code: fresh.code });
                showToast(`Accepted! All ${fresh.maxSlots}/${fresh.maxSlots} slots are FULL & LOCKED.`, 'success');
            } else {
                broadcastEvent('DONOR_ACCEPTED', { requestId: fresh.id });
                showToast(`Confirmed! You locked Slot ${fresh.acceptedDonors.length}/${fresh.maxSlots}.`, 'success');
            }
            refreshAllUI();
        }
    });
}

// ============================================================
// Donor Emergency Alerts Portal Rendering
// ============================================================
function renderAlertsPortal() {
    loadAllState();
    const myDonor = getActiveDonor();
    const summaryEl = document.getElementById('activeDonorSummary');
    const badgeEl = document.getElementById('activeDonorEligBadge');
    const clearBtn = document.getElementById('clearDonorBtn');

    if (myDonor) {
        const elig = getDonorEligibility(myDonor);
        summaryEl.textContent = `${myDonor.name} (${myDonor.roll}) • Blood Group: ${myDonor.group}`;
        badgeEl.innerHTML = elig.eligible
            ? `<span class="status-pill status-accepted"><i class="fa-solid fa-circle-check"></i> ELIGIBLE NOW</span> ${isAlarmArmed ? '<span class="status-pill status-accepted">Alarm Armed</span>' : ''}`
            : `<span class="status-pill status-pending-a2"><i class="fa-solid fa-clock"></i> Cooldown — ${elig.daysLeft}d left</span>`;
        clearBtn.style.display = 'inline-flex';
    } else {
        summaryEl.textContent = 'No donor selected — enter your Roll No to accept slots';
        badgeEl.innerHTML = isAlarmArmed ? `<span class="status-pill status-accepted"><i class="fa-solid fa-volume-high"></i> Warning Alarm Armed (All Groups)</span>` : '';
        clearBtn.style.display = 'none';
    }

    const filterMode = document.getElementById('alertsFilterSelect')?.value || 'open';
    const groupFilter = document.getElementById('alertsGroupFilter')?.value || '';

    let list = [...requests];
    if (filterMode === 'open') list = list.filter((r) => r.status === STATUS.ACTIVE && !r.isLocked);
    if (filterMode === 'my_group' && myDonor) {
        list = list.filter((r) => (COMPATIBLE_MAP[r.p_group] || [r.p_group]).includes(myDonor.group));
    }
    if (groupFilter) list = list.filter((r) => r.p_group === groupFilter);

    const grid = document.getElementById('alertsGrid');
    const countEl = document.getElementById('alertsCountSummary');
    countEl.textContent = `${list.length} alert(s) shown`;

    if (!list.length) {
        grid.innerHTML = `<div class="feature-card" style="grid-column:1 / -1; text-align:center; padding:2.2rem;">
            <i class="fa-solid fa-circle-check" style="font-size:2rem; color:var(--success); margin-bottom:0.5rem;"></i>
            <h3>No Active Emergency Alerts</h3>
            <p>Whenever a blood request is sent, it appears here IMMEDIATELY with no approval delay and rings a loud warning alarm on connected phones.</p>
        </div>`;
        return;
    }

    grid.innerHTML = list.map((req) => {
        const filled = req.acceptedDonors.length;
        const pct = Math.min(100, Math.round((filled / req.maxSlots) * 100));
        const isFull = req.isLocked || filled >= req.maxSlots || req.status !== STATUS.ACTIVE;
        const alreadyMine = myDonor && req.acceptedDonors.some((a) => normRoll(a.roll) === normRoll(myDonor.roll));
        const myElig = myDonor ? getDonorEligibility(myDonor) : null;
        const myGroupMatch = myDonor ? (COMPATIBLE_MAP[req.p_group] || [req.p_group]).includes(myDonor.group) : false;

        let btnHtml = '';
        if (isFull) {
            btnHtml = `<button type="button" class="btn btn-outline-light" style="width:100%;" disabled><i class="fa-solid fa-lock"></i> FULL / CLOSED — ${filled}/${req.maxSlots}</button>`;
        } else if (alreadyMine) {
            btnHtml = `<button type="button" class="btn btn-success-solid" style="width:100%;" disabled><i class="fa-solid fa-check-double"></i> You Accepted This Request</button>`;
        } else if (!myDonor) {
            btnHtml = `<div style="display:flex; gap:6px; flex-wrap:wrap;">
                <button type="button" class="btn btn-gold" style="flex:1;" onclick="document.getElementById('myDonorRollInput').focus(); showToast('Enter your Roll No above to accept.','info');"><i class="fa-solid fa-user-check"></i> Enter Roll No</button>
                <button type="button" class="btn btn-danger-solid" onclick="openDonorAlarmModal('${esc(req.id)}')"><i class="fa-brands fa-whatsapp"></i> 1-Click WA</button>
            </div>`;
        } else if (!myGroupMatch) {
            btnHtml = `<button type="button" class="btn btn-outline-light" style="width:100%;" disabled>Group Mismatch (Needs ${esc(req.p_group)})</button>`;
        } else if (!myElig.eligible) {
            btnHtml = `<button type="button" class="btn btn-outline-light" style="width:100%;" disabled>Cooldown (${myElig.daysLeft}d left)</button>`;
        } else {
            btnHtml = `<button type="button" class="btn btn-danger-solid" style="width:100%;" onclick="requestDonorAccept('${esc(req.id)}')"><i class="fa-solid fa-hand-holding-medical"></i> Accept Slot ${filled + 1}/${req.maxSlots}</button>`;
        }

        const chips = req.acceptedDonors.map((d) => `<span class="accepted-chip">#${d.slotNumber} ${esc(d.name)} (${esc(d.group)})</span>`).join('');
        const cls = isFull ? 'alert-card is-full' : (myDonor && (!myElig.eligible || !myGroupMatch) ? 'alert-card is-ineligible' : 'alert-card');

        return `
            <div class="${cls}" id="alert-card-${esc(req.id)}">
                <div class="alert-card-head">
                    <div>
                        <span class="status-pill ${isFull ? 'status-full' : 'status-accepted'}">${isFull ? 'FULL / CLOSED' : 'LIVE EMERGENCY'}</span>
                        <span class="status-pill">${esc(req.code)}</span>
                        <h3 style="color:var(--mandi-navy); margin-top:5px;">${esc(req.p_name)} (${esc(req.p_reason)})</h3>
                    </div>
                    <div class="blood-chip">${esc(req.p_group)}</div>
                </div>
                <div class="alert-meta">
                    <div><strong>Age:</strong> ${esc(req.p_age)}</div>
                    <div><strong>Date:</strong> ${esc(req.date)}</div>
                    <div><strong>Hospital:</strong> ${esc(req.h_name)}${req.h_address ? ', ' + esc(req.h_address) : ''}</div>
                    <div><strong>Contact:</strong> ${esc(req.r_name)} (${esc(req.r_mobile)})</div>
                </div>
                <div class="slot-progress-wrap">
                    <div class="slot-progress-label">
                        <span>Accepted Donors</span>
                        <span>${filled} / ${req.maxSlots} ${isFull ? '(FULL)' : `(${req.maxSlots - filled} left)`}</span>
                    </div>
                    <div class="slot-progress-bar"><div class="slot-progress-fill ${isFull ? 'full' : ''}" style="width:${pct}%"></div></div>
                    ${chips ? `<div class="accepted-chips">${chips}</div>` : '<div class="meta-sub">No donors accepted yet.</div>'}
                </div>
                <div style="margin-top:0.85rem;">${btnHtml}</div>
            </div>
        `;
    }).join('');
}

function openSlotDetailsModal(reqId) {
    loadAllState();
    const req = requests.find((r) => r.id === reqId);
    if (!req) return;
    const filled = req.acceptedDonors.length;
    const rows = req.acceptedDonors.length
        ? req.acceptedDonors.map((d) => `<tr><td>${d.slotNumber}/${req.maxSlots}</td><td>${esc(d.name)}</td><td>${esc(d.roll)}</td><td>${esc(d.group)}</td><td>+91 ${esc(d.whatsapp)}</td><td>${fmtDateTime(d.acceptedAt)}</td></tr>`).join('')
        : '<tr><td colspan="6">No donors accepted yet.</td></tr>';
    document.getElementById('slotDetailsBody').innerHTML = `
        <div class="info-note"><strong>${esc(req.code)}</strong> — ${esc(req.p_name)} (${esc(req.p_group)}) • Status: <strong>${esc(req.status)}</strong> (${filled}/${req.maxSlots} filled)</div>
        <div style="overflow-x:auto; margin-top:0.75rem;">
            <table style="min-width:480px;"><thead><tr><th>Slot</th><th>Name</th><th>Roll</th><th>Group</th><th>WhatsApp</th><th>Time</th></tr></thead><tbody>${rows}</tbody></table>
        </div>
    `;
    document.getElementById('slotDetailsModal').style.display = 'flex';
}
function closeSlotDetailsModal() {
    document.getElementById('slotDetailsModal').style.display = 'none';
}

// ============================================================
// KPIs, Badges & Global Refresh
// ============================================================
function refreshAllUI() {
    const eligCount = donors.filter((d) => getDonorEligibility(d).eligible).length;
    const openReqs = requests.filter((r) => r.status === STATUS.ACTIVE && !r.isLocked);
    const fullReqs = requests.filter((r) => r.status !== STATUS.ACTIVE || r.isLocked);

    const setText = (id, val) => { const el = document.getElementById(id); if (el) el.textContent = val; };
    setText('homeKpiDonors', donors.length);
    setText('homeKpiEligible', `${eligCount} eligible now`);
    setText('homeKpiRequests', requests.length);
    setText('homeKpiAccepted', `${openReqs.length} active / ${fullReqs.length} full`);
    setText('homeKpiDaily', dailyDonations.length);
    setText('homeKpiCamp', campRegs.length);

    ['navAlertBadge', 'bnavAlertBadge'].forEach((id) => {
        const b = document.getElementById(id);
        if (!b) return;
        if (openReqs.length > 0) {
            b.style.display = 'inline-flex';
            b.textContent = openReqs.length;
            b.classList.add('pulse');
        } else {
            b.style.display = 'none';
            b.classList.remove('pulse');
        }
    });

    const strip = document.getElementById('homeLiveEmergencyStrip');
    const stripTxt = document.getElementById('homeLiveEmergencyText');
    if (strip && stripTxt) {
        if (openReqs.length > 0) {
            const top = openReqs[0];
            strip.classList.remove('hidden');
            stripTxt.textContent = `${openReqs.length} Active Alert${openReqs.length === 1 ? '' : 's'} — Urgent ${top.p_group} at ${top.h_name} (${top.maxSlots - top.acceptedDonors.length}/${top.maxSlots} slot left)`;
        } else {
            strip.classList.add('hidden');
        }
    }

    if (document.getElementById('alerts')?.classList.contains('active')) renderAlertsPortal();
    if (document.getElementById('adminDashboard')?.style.display === 'block') loadAdminData();
}

// ============================================================
// Admin Controls & Tables (Zero Approval Flow)
// ============================================================
function adminLogin(e) {
    validateAndRun(e, () => {
        const u = cleanInput(document.getElementById('adminUser').value);
        const p = document.getElementById('adminPass').value;
        if (u === (safeLocalGet(STORAGE_KEYS.adminUser) || 'admin') &&
            p === (safeLocalGet(STORAGE_KEYS.adminPass) || 'nss72')) {
            document.getElementById('adminLoginBox').style.display = 'none';
            document.getElementById('adminDashboard').style.display = 'block';
            loadAdminData();
            showToast('Welcome to Admin Control Panel!', 'success');
        } else {
            showToast('Invalid admin credentials.', 'error');
        }
    });
}

function adminLogout() {
    document.getElementById('adminDashboard').style.display = 'none';
    document.getElementById('adminLoginBox').style.display = 'block';
}

function openWebhookModal() {
    const cfg = loadWaConfig();
    document.getElementById('wa_webhook_url').value = cfg.webhookUrl || DEFAULT_N8N_WEBHOOK_URL;
    document.getElementById('webhookModal').style.display = 'flex';
}
function closeWebhookModal() {
    document.getElementById('webhookModal').style.display = 'none';
}
function saveWebhookConfig(e) {
    e.preventDefault();
    const cfg = {
        webhookUrl: cleanInput(document.getElementById('wa_webhook_url').value) || DEFAULT_N8N_WEBHOOK_URL,
        sendParallel: true
    };
    safeLocalSet(STORAGE_KEYS.waConfig, JSON.stringify(cfg));
    apiPost('./api/config/webhook', cfg).catch(() => {});
    closeWebhookModal();
    showToast('WhatsApp webhook URL saved!', 'success');
}

function getStatusPillHtml(r) {
    if (r.status === STATUS.ACTIVE && !r.isLocked) return `<span class="status-pill status-accepted">Live Alert</span>`;
    if (r.status === STATUS.FULFILLED) return `<span class="status-pill status-full"><i class="fa-solid fa-lock"></i> FULL</span>`;
    if (r.status === STATUS.CLOSED || r.isLocked) return `<span class="status-pill status-full"><i class="fa-solid fa-lock"></i> Closed</span>`;
    return `<span class="status-pill">${esc(r.status)}</span>`;
}

function loadAdminData() {
    loadAllState();
    document.getElementById('requestsTableBody').innerHTML = requests.map((r, i) => {
        const filled = r.acceptedDonors.length;
        const matchedCount = getMatchingDonorsForRequest(r, false, false).length;
        return `<tr>
            <td><strong>${esc(r.code)}</strong><br>${esc(r.p_name)} (Age ${esc(r.p_age)})</td>
            <td><strong>${esc(r.p_group)}</strong><span class="meta-sub">${r.maxSlots} unit${r.maxSlots === 1 ? '' : 's'} • ${matchedCount} WA #</span></td>
            <td>${esc(r.h_name)}<span class="meta-sub">${esc(r.r_name)} • ${esc(r.r_mobile)}</span></td>
            <td>${getStatusPillHtml(r)}</td>
            <td><strong>${filled}/${r.maxSlots}</strong><br><button class="btn-match" style="margin-top:3px;" onclick="openSlotDetailsModal('${esc(r.id)}')">Slots</button></td>
            <td><div class="action-btns">
                <button class="btn-alarm" onclick="openDonorAlarmModal('${esc(r.id)}')"><i class="fa-solid fa-bolt"></i> Send WA & Alarm</button>
                <button class="btn-match" onclick="findMatches('${esc(r.p_group)}')">Match</button>
                <button class="btn-delete" onclick="moveToBin('Blood Request',${i})">Del</button>
            </div></td>
        </tr>`;
    }).join('') || '<tr><td colspan="6">No blood requests yet.</td></tr>';

    document.getElementById('postDonationTableBody').innerHTML = postDonations.map((pd, i) =>
        `<tr><td>${esc(pd.name)}</td><td>${esc(pd.roll)}</td><td>${esc(pd.hospital)}</td><td>${esc(pd.date)}</td><td>${esc(pd.group)}</td><td><button class="btn-delete" onclick="moveToBin('Post-Donation Record',${i})">Del</button></td></tr>`
    ).join('') || '<tr><td colspan="6">No records</td></tr>';

    document.getElementById('dailyDonationsTableBody').innerHTML = dailyDonations.map((dd, i) =>
        `<tr><td>${esc(dd.name)}</td><td>${esc(dd.roll)}</td><td>${esc(dd.year)}/${esc(dd.semester)}/${esc(dd.shift)}</td><td>${esc(dd.group)}</td><td>${esc(dd.mobile)}</td><td>${esc(dd.whatsapp)}</td><td>${esc(dd.age)}</td><td><button class="btn-delete" onclick="moveToBin('Daily Donation',${i})">Del</button></td></tr>`
    ).join('') || '<tr><td colspan="8">No records</td></tr>';

    const gf = document.getElementById('donorGroupFilter').value;
    const fd = gf ? donors.filter((d) => d.group === gf) : donors;
    document.getElementById('donorsTableBody').innerHTML = fd.map((d) => {
        const idx = donors.indexOf(d);
        return `<tr><td>${esc(d.name)}</td><td>${esc(d.roll)}</td><td>${esc(d.year)}/${esc(d.semester)}/${esc(d.shift)}</td><td>${esc(d.group)}</td><td>${esc(d.mobile)}</td><td>${esc(d.whatsapp)}</td><td>${esc(d.lastDonated)}</td><td><button class="btn-delete" onclick="moveToBin('Registered Donor',${idx})">Del</button></td></tr>`;
    }).join('') || '<tr><td colspan="8">No donors</td></tr>';

    document.getElementById('campTableBody').innerHTML = campRegs.map((c, i) =>
        `<tr><td>${esc(c.name)}</td><td>${esc(c.roll)}</td><td>${esc(c.dept)}/${esc(c.year)}/${esc(c.semester)}</td><td>${esc(c.partv)}</td><td>${esc(c.group)}</td><td>${esc(c.mobile)}</td><td>${esc(c.whatsapp)}</td><td><button class="btn-delete" onclick="moveToBin('Camp Registration',${i})">Del</button></td></tr>`
    ).join('') || '<tr><td colspan="8">No camp registrations</td></tr>';

    document.getElementById('recycleBinTableBody').innerHTML = recycleBin.map((b, i) =>
        `<tr><td>${esc(b.category)}</td><td>${esc(b.data?.name || b.data?.p_name || '')}</td><td><button class="btn-restore" onclick="restoreFromBin(${i})">Restore</button> <button class="btn-delete" onclick="permanentDelete(${i})">Purge</button></td></tr>`
    ).join('') || '<tr><td colspan="3">Empty</td></tr>';

    renderEligibilityAnalysis();
}

function renderEligibilityAnalysis() {
    const f = document.getElementById('eligFilter').value;
    let ok = 0, no = 0;
    const rows = donors.map((d) => {
        const e = getDonorEligibility(d);
        e.eligible ? ok++ : no++;
        if (f === 'eligible' && !e.eligible) return '';
        if (f === 'cooling' && e.eligible) return '';
        return `<tr><td>${esc(d.name)}</td><td>${esc(d.roll)}</td><td>${esc(d.group)}</td><td>${e.firstTime ? 'First Time' : fmtDate(e.last)}</td><td>${e.firstTime ? '-' : e.daysSince}</td><td>${e.firstTime ? 'Now' : fmtDate(e.nextDate)}</td><td><span class="status-pill ${e.eligible ? 'status-accepted' : 'status-pending-a2'}">${e.eligible ? 'Eligible' : e.daysLeft + 'd left'}</span></td></tr>`;
    }).join('');
    document.getElementById('eligSummary').innerHTML = `<span>Eligible Now: <b>${ok}</b></span><span>Cooling Down: <b>${no}</b></span>`;
    document.getElementById('eligTableBody').innerHTML = rows || '<tr><td colspan="7">No donors</td></tr>';
}

function findMatches(g) {
    const exact = donors.filter((d) => d.group === g);
    const compat = donors.filter((d) => d.group !== g && (COMPATIBLE_MAP[g] || [g]).includes(d.group));
    const row = (d, tag) => `<tr><td>${esc(d.name)}</td><td>${esc(d.group)} <span class="meta-sub">${tag}</span></td><td>+91 ${esc(d.whatsapp)}</td><td>${getDonorEligibility(d).eligible ? 'Eligible' : 'Cooldown'}</td></tr>`;
    const html = (exact.length || compat.length)
        ? `<table style="min-width:420px;"><thead><tr><th>Name</th><th>Group</th><th>WhatsApp</th><th>Status</th></tr></thead><tbody>${exact.map((d) => row(d, 'Exact Match')).join('')}${compat.map((d) => row(d, 'Compatible')).join('')}</tbody></table>`
        : 'No matching donors found.';
    document.getElementById('matchModalBody').innerHTML = html;
    document.getElementById('matchModal').style.display = 'flex';
}
function closeMatchModal() { document.getElementById('matchModal').style.display = 'none'; }

function moveToBin(cat, i) {
    const map = { 'Blood Request': requests, 'Daily Donation': dailyDonations, 'Registered Donor': donors, 'Camp Registration': campRegs, 'Post-Donation Record': postDonations };
    const keys = { 'Blood Request': STORAGE_KEYS.requests, 'Daily Donation': STORAGE_KEYS.daily, 'Registered Donor': STORAGE_KEYS.donors, 'Camp Registration': STORAGE_KEYS.camp, 'Post-Donation Record': STORAGE_KEYS.post };
    const item = map[cat].splice(i, 1)[0];
    recycleBin.push({ category: cat, data: item });
    saveList(keys[cat], map[cat]);
    saveList(STORAGE_KEYS.bin, recycleBin);
    refreshAllUI();
}
function restoreFromBin(i) {
    const b = recycleBin.splice(i, 1)[0];
    const map = { 'Blood Request': requests, 'Daily Donation': dailyDonations, 'Registered Donor': donors, 'Camp Registration': campRegs, 'Post-Donation Record': postDonations };
    const keys = { 'Blood Request': STORAGE_KEYS.requests, 'Daily Donation': STORAGE_KEYS.daily, 'Registered Donor': STORAGE_KEYS.donors, 'Camp Registration': STORAGE_KEYS.camp, 'Post-Donation Record': STORAGE_KEYS.post };
    map[b.category].push(b.data);
    saveList(keys[b.category], map[b.category]);
    saveList(STORAGE_KEYS.bin, recycleBin);
    refreshAllUI();
}
function permanentDelete(i) { recycleBin.splice(i, 1); saveList(STORAGE_KEYS.bin, recycleBin); loadAdminData(); }
function clearRecycleBin() { recycleBin = []; saveList(STORAGE_KEYS.bin, []); loadAdminData(); }

function updateAcademicStatusUI() {
    const btn = document.getElementById('acadStatusBtn');
    if (btn) btn.textContent = academicClosedDate ? 'Academic Closed' : 'Academic Open';
}
function toggleAcademicStatus() {
    const pass = prompt('Enter Academic Password:');
    if (pass !== (safeLocalGet(STORAGE_KEYS.acadPass) || 'nss72')) return showToast('Incorrect academic password.', 'error');
    if (!academicClosedDate) { academicClosedDate = String(Date.now()); safeLocalSet(STORAGE_KEYS.acadClosed, academicClosedDate); }
    else { academicClosedDate = null; safeLocalRemove(STORAGE_KEYS.acadClosed); }
    updateAcademicStatusUI();
}
function processAcademicExpiry() {
    if (!academicClosedDate) return showToast('Close academic session first.', 'warning');
    const isFinal = (y) => y && y.toLowerCase().includes('final year');
    donors.filter((d) => isFinal(d.year)).forEach((d) => recycleBin.push({ category: 'Registered Donor', data: d }));
    donors = donors.filter((d) => !isFinal(d.year));
    saveList(STORAGE_KEYS.donors, donors);
    saveList(STORAGE_KEYS.bin, recycleBin);
    refreshAllUI();
    showToast('Expired final year donors moved to Recycle Bin.', 'success');
}

function openWaModal() { document.getElementById('waGroupModal').style.display = 'flex'; }
function closeWaModal() { document.getElementById('waGroupModal').style.display = 'none'; }
function joinWhatsAppGroup() { closeWaModal(); }

function openPasswordModal() { document.getElementById('passwordModal').style.display = 'flex'; }
function closePasswordModal() { document.getElementById('passwordModal').style.display = 'none'; }
function changeAdminCredentials(e) {
    validateAndRun(e, () => {
        if (document.getElementById('old_pass').value !== (safeLocalGet(STORAGE_KEYS.adminPass) || 'nss72')) return showToast('Wrong old password.', 'error');
        if (document.getElementById('new_pass').value !== document.getElementById('confirm_pass').value) return showToast('Passwords do not match.', 'error');
        safeLocalSet(STORAGE_KEYS.adminUser, cleanInput(document.getElementById('new_user').value));
        safeLocalSet(STORAGE_KEYS.adminPass, document.getElementById('new_pass').value);
        closePasswordModal();
        showToast('Admin credentials updated!', 'success');
    });
}
function openAcadKeyModal() { document.getElementById('acadKeyModal').style.display = 'flex'; }
function closeAcadKeyModal() { document.getElementById('acadKeyModal').style.display = 'none'; }
function changeAcademicPassword(e) {
    validateAndRun(e, () => {
        if (document.getElementById('acad_old_pass').value !== (safeLocalGet(STORAGE_KEYS.acadPass) || 'nss72')) return showToast('Wrong current key.', 'error');
        if (document.getElementById('acad_new_pass').value !== document.getElementById('acad_confirm_pass').value) return showToast('Keys do not match.', 'error');
        safeLocalSet(STORAGE_KEYS.acadPass, document.getElementById('acad_new_pass').value);
        closeAcadKeyModal();
        showToast('Academic key updated!', 'success');
    });
}

// ============================================================
// CSV / Excel Exports
// ============================================================
function csvCell(v) { return `"${String(v ?? '').replace(/"/g, '""')}"`; }
function triggerDownload(csv, name) {
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob(['\uFEFF' + csv], { type: 'text/csv;charset=utf-8' }));
    a.download = name; document.body.appendChild(a); a.click(); a.remove();
}
function downloadDailyDonationsExcel() { triggerDownload('Name,Roll,Year,Sem,Shift,Group,Mobile,WhatsApp,Age\n' + dailyDonations.map((d) => [d.name, d.roll, d.year, d.semester, d.shift, d.group, d.mobile, d.whatsapp, d.age].map(csvCell).join(',')).join('\n'), 'NSS_Daily_Donations.csv'); }
function downloadDonorsExcel() { triggerDownload('Name,Roll,Year,Sem,Shift,Group,Mobile,WhatsApp,LastDonated\n' + donors.map((d) => [d.name, d.roll, d.year, d.semester, d.shift, d.group, d.mobile, d.whatsapp, d.lastDonated].map(csvCell).join(',')).join('\n'), 'NSS_Registered_Donors.csv'); }
function downloadCampExcel() { triggerDownload('Name,Roll,Dept,Year,Sem,PartV,Group,Mobile,WhatsApp\n' + campRegs.map((c) => [c.name, c.roll, c.dept, c.year, c.semester, c.partv, c.group, c.mobile, c.whatsapp].map(csvCell).join(',')).join('\n'), 'NSS_Camp_Registrations.csv'); }
function downloadPostDonationExcel() { triggerDownload('Name,Roll,Hospital,Date,Group\n' + postDonations.map((p) => [p.name, p.roll, p.hospital, p.date, p.group].map(csvCell).join(',')).join('\n'), 'NSS_Post_Donation_Records.csv'); }
