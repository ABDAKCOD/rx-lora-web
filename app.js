/* Panel remoto MQTT del RX LoRa.
 * Requiere mqtt.js (cargado desde CDN en index.html).
 * Se conecta por WebSocket seguro al broker y usa los topics:
 *   <base>/status, <base>/cmd, <base>/ack, <base>/availability
 */
'use strict';

const $ = (id) => document.getElementById(id);

const DEFAULTS = {
  broker: 'wss://broker.hivemq.com:8884/mqtt',
  base: 'rxlora/rx1',
};

let client = null;
let currentBase = '';
let cmdKey = '';
let unlocked = false;
let pendingUnlock = false;
let unlockTimer = null;

/* ------------------------- Configuración ------------------------- */

function loadSettings() {
  let saved = {};
  try { saved = JSON.parse(localStorage.getItem('rxmqtt') || '{}'); } catch (_) { saved = {}; }
  $('broker').value = saved.broker || DEFAULTS.broker;
  $('base').value = saved.base || DEFAULTS.base;
}

function saveSettings() {
  localStorage.setItem('rxmqtt', JSON.stringify({
    broker: $('broker').value.trim(),
    base: $('base').value.trim(),
  }));
}

/* ------------------------- Utilidades UI ------------------------- */

function setConn(text, cls) {
  const el = $('conn');
  el.textContent = text;
  el.className = 'badge ' + cls;
}

function setValue(id, text, cls) {
  const el = $(id);
  if (!el) return;
  el.textContent = text;
  el.className = 'value ' + (cls || '');
}

function appendLog(line) {
  const log = $('log');
  const stamp = new Date().toLocaleTimeString();
  log.textContent = `[${stamp}] ${line}\n` + log.textContent;
}

/* ------------------------- Conexión MQTT ------------------------ */

function connect() {
  if (typeof mqtt === 'undefined') {
    appendLog('No se pudo cargar mqtt.js desde el CDN; revisa la conexión.');
    return;
  }
  saveSettings();
  if (client) {
    client.end(true);
    client = null;
  }

  const broker = $('broker').value.trim();
  const base = $('base').value.trim().replace(/\/+$/, '');
  if (!broker || !base) {
    appendLog('Broker y base de topics son obligatorios');
    return;
  }
  if (base !== currentBase) {
    unlocked = false;
    cmdKey = '';
    showLock('');
  }
  currentBase = base;

  setConn('Conectando…', 'warn');
  client = mqtt.connect(broker, {
    reconnectPeriod: 5000,
    connectTimeout: 8000,
    clientId: 'rxweb-' + Math.random().toString(16).slice(2, 10),
  });

  client.on('connect', () => {
    setConn('Broker conectado', 'ok');
    client.subscribe(
      [`${base}/status`, `${base}/ack`, `${base}/availability`],
      { qos: 1 }
    );
    appendLog('Conectado a ' + broker);
  });

  client.on('reconnect', () => setConn('Reconectando…', 'warn'));
  client.on('close', () => setConn('Desconectado', 'off'));
  client.on('error', (err) => appendLog('Error MQTT: ' + err.message));

  client.on('message', (topic, payload) => {
    const text = payload.toString();
    if (topic === `${base}/status`) {
      updateStatus(text);
    } else if (topic === `${base}/availability`) {
      updateAvailability(text);
    } else if (topic === `${base}/ack`) {
      handleAck(text);
    }
  });
}

/* ------------------------- Datos del RX ------------------------- */

function updateAvailability(text) {
  const el = $('avail');
  if (text === 'online') {
    el.textContent = 'RX en línea';
    el.className = 'badge ok';
  } else {
    el.textContent = 'RX fuera de línea';
    el.className = 'badge off';
  }
}

function updateStatus(text) {
  let d;
  try { d = JSON.parse(text); } catch (_) { return; }

  const l = d.latest || {};

  setValue('ph',
    l.ph_ok ? Number(l.ph).toFixed(2) : (l.ph_estimated ? '≈' + Number(l.ph).toFixed(2) : '--'),
    l.ph_ok ? 'ok' : 'warn');
  $('ph_sub').textContent = l.ph_ok
    ? averageText(d.ph_stats, 'pH')
    : (l.ph_estimated ? 'Estimado; sin calibrar' : 'Sin lectura válida');

  setValue('tds',
    l.tds_ok ? Number(l.tds).toFixed(1) : (l.tds_estimated ? '≈' + Number(l.tds).toFixed(1) : '--'),
    l.tds_ok ? 'ok' : 'warn');
  $('tds_sub').textContent = l.tds_ok
    ? averageText(d.tds_stats, 'TDS')
    : (l.tds_estimated ? 'Estimado; sin calibrar' : 'Sin lectura válida');

  setValue('orp', l.orp_valid ? Number(l.orp_mv).toFixed(1) : '--', l.orp_valid ? 'ok' : 'warn');
  $('orp_sub').textContent = l.orp_valid ? '' : 'Sin lectura válida';

  setValue('temp', l.temp_valid ? Number(l.temp_c).toFixed(1) : '--', l.temp_valid ? 'ok' : 'warn');
  $('temp_sub').textContent = l.temp_valid ? '' : 'Sin lectura válida';

  const motorNames = ['STOP', 'DIR_A', 'DIR_B'];
  setValue('motor', motorNames[l.motor_state] || '?', 'ok');
  $('motor_sub').textContent = 'Habilitación lógica: ' + (l.motor_power ? 'ON' : 'OFF');

  $('radio').textContent = `RX ${d.rx_total || 0} · OK ${d.crc_ok || 0} · Err ${d.crc_err || 0}`;
  $('radio_sub').textContent = `Guardados: ${d.stored || 0} · Paquete: ${d.pkt_id || 0}`;

  const link = d.link || {};
  const sched = d.schedule || {};
  const linkState = link.pending
    ? `Orden ${link.sequence} pendiente de ACK`
    : 'Sin orden pendiente';
  $('link').textContent =
    `${linkState} · ${sched.sample_in_progress ? 'Muestreo en curso' : 'Sin muestreo'} · ` +
    `${sched.time_valid ? 'reloj OK' : 'sin hora'} · ${sched.enabled ? 'auto ON' : 'auto OFF'}`;
  $('decision').textContent = sched.decision || '';
  $('updated').textContent = 'Actualizado: ' + new Date().toLocaleTimeString();
  $('sched_enabled').checked = !!sched.enabled;
}

function averageText(stats, label) {
  if (!stats || !stats.count) return 'Sin datos válidos';
  return `${label} prom: ${Number(stats.average).toFixed(2)} · mín: ${stats.min} · máx: ${stats.max}`;
}

/* ------------------------- Candado de control ------------------- */

function showLock(message) {
  $('lock').classList.remove('hidden');
  $('lock_msg').textContent = message || '';
}

function hideLock() {
  $('lock').classList.add('hidden');
  $('lock_msg').textContent = '';
}

function requestUnlock() {
  const key = $('key').value;
  if (!key) {
    $('lock_msg').textContent = 'Introduce la clave.';
    return;
  }
  if (!client || !client.connected) {
    $('lock_msg').textContent = 'Sin conexión MQTT todavía.';
    return;
  }
  pendingUnlock = true;
  $('lock_msg').textContent = 'Validando con el RX…';
  client.publish(`${currentBase}/cmd`, JSON.stringify({ action: 'auth', key }), { qos: 1 });
  clearTimeout(unlockTimer);
  unlockTimer = setTimeout(() => {
    if (pendingUnlock) {
      pendingUnlock = false;
      $('lock_msg').textContent = 'Sin respuesta del RX (¿está conectado al broker?).';
    }
  }, 8000);
}

function handleAck(text) {
  appendLog('ACK RX: ' + text);
  let d;
  try { d = JSON.parse(text); } catch (_) { return; }

  if (d.action === 'auth') {
    pendingUnlock = false;
    clearTimeout(unlockTimer);
    if (d.ok) {
      cmdKey = $('key').value;
      unlocked = true;
      hideLock();
      appendLog('Control desbloqueado');
    } else {
      $('lock_msg').textContent = 'Clave inválida.';
    }
    return;
  }
  if (!d.ok && String(d.message || '').includes('Clave invalida')) {
    unlocked = false;
    cmdKey = '';
    showLock('La clave ya no es válida; vuelve a introducirla.');
  }
}

/* ------------------------- Órdenes ------------------------------ */

function publishCmd(obj, confirmText) {
  if (!unlocked) {
    showLock('Introduce la clave para enviar órdenes.');
    return;
  }
  if (!client || !client.connected) {
    appendLog('Sin conexión MQTT; no se envió la orden');
    return;
  }
  if (confirmText && !window.confirm(confirmText)) return;
  const payload = Object.assign({ key: cmdKey }, obj);
  client.publish(`${currentBase}/cmd`, JSON.stringify(payload), { qos: 1 });
  appendLog('Enviado: ' + JSON.stringify(obj));
}

/* ------------------------- Eventos ------------------------------ */

$('apply').addEventListener('click', connect);
$('unlock').addEventListener('click', requestUnlock);
$('key').addEventListener('keydown', (e) => {
  if (e.key === 'Enter') requestUnlock();
});
$('view_only').addEventListener('click', hideLock);

$('sample').addEventListener('click', () => publishCmd({ action: 'sample' }));

$('irr_on').addEventListener('click', () => {
  const sec = Number($('irr_sec').value);
  if (!Number.isInteger(sec) || sec < 1 || sec > 21600) {
    appendLog('Duración inválida: entero entre 1 y 21600 s');
    return;
  }
  publishCmd({ action: 'irrigation_start', duration_sec: sec },
    `¿Iniciar riego por ${sec} s?`);
});

$('irr_off').addEventListener('click', () =>
  publishCmd({ action: 'irrigation_stop' }, '¿Detener el riego?'));

$('sync').addEventListener('click', () =>
  publishCmd({ action: 'time_sync', epoch_ms: Date.now() }));

$('sched_enabled').addEventListener('change', (e) =>
  publishCmd({ action: 'schedule_enable', enabled: e.target.checked }));

/* ------------------------- Arranque ----------------------------- */

loadSettings();
connect();
