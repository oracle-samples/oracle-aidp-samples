import {a2appClient} from './a2app.mjs';
import {chart} from './charts.mjs';

const target = document.querySelector('#app');
const newSession = document.querySelector('#new-session');
const sessionStatus = document.querySelector('#session-status');
const controller = new AbortController();
try {
  const response = await fetch('/api/config', {credentials: 'same-origin'});
  if (!response.ok) throw new Error('The local client configuration is unavailable.');
  const config = await response.json();
  if (typeof config.agentKey !== 'string' || typeof config.catalogId !== 'string'
      || typeof config.contextId !== 'string' || !config.contextId) {
    throw new Error('The local client configuration is incomplete.');
  }
  const title = typeof config.title === 'string' ? config.title : 'Agent application';
  document.title = title;
  document.querySelector('#title').textContent = title;
  newSession.disabled = false;
  newSession.onclick = async () => {
    if (newSession.disabled || !window.confirm('Start a fresh app session? Prepared data will be kept. '
        + 'Previous sessions remain stored and any running work will continue. '
        + 'Other tabs using this local preview must reload to reconnect.')) return;
    newSession.disabled = true;
    sessionStatus.textContent = 'Starting a new app session. Waiting for any current local request to finish…';
    try {
      const result = await fetch('/api/apps/' + encodeURIComponent(config.agentKey) + '/session', {
        method: 'POST', credentials: 'same-origin',
        headers: {'Content-Type': 'application/json', 'X-A2App-Context': config.contextId}, body: '{}',
      });
      const value = await result.json();
      if (!result.ok) throw new Error(value.error || 'Could not start a new app session.');
      controller.abort();
      window.location.reload();
    } catch (error) {
      sessionStatus.textContent = error instanceof Error ? error.message : String(error);
      newSession.disabled = false;
    }
  };
  await a2appClient(config.agentKey, target, chart, config.catalogId, {
    timeZone: config.displayTimeZone, contextId: config.contextId, signal: controller.signal,
  });
} catch (error) {
  const alert = document.createElement('p');
  alert.className = 'error';
  alert.setAttribute('role', 'alert');
  alert.textContent = error instanceof Error ? error.message : String(error);
  target.replaceChildren(alert);
}
