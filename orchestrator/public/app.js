import { createDrafts, buildProfile, profileNames } from './drafts.mjs';
const drafts = createDrafts();
const $ = (id) => document.getElementById(id);
const selected = new Set(
  Array.from({ length: 6 }, (_, i) => `client-${i + 1}`),
);
let acting = false;
export async function api(path, payload) {
  const response = await fetch(path, {
    method: payload === undefined ? 'GET' : 'POST',
    headers:
      payload === undefined ? {} : { 'content-type': 'application/json' },
    body: payload === undefined ? undefined : JSON.stringify(payload),
  });
  const data = await response.json();
  if (!response.ok) {
    throw new Error(
      data.error ??
        data.errorMessage ??
        `HTTP ${response.status}: ${data.phase ?? 'Anfrage fehlgeschlagen'}`,
    );
  }
  return data;
}
function showError(error) {
  $('error').hidden = false;
  $('error').textContent = error.message;
}
function element(tag, text) {
  const el = document.createElement(tag);
  if (text !== undefined) {
    el.textContent = text;
  }
  return el;
}
function button(text, action) {
  const el = element('button', text);
  el.type = 'button';
  el.disabled = acting;
  el.addEventListener('click', () => act(action));
  return el;
}
function profile(name = $('profile').value) {
  return buildProfile(name, $('duration').value, $('batch').value);
}
function render(data) {
  const rows = [];
  for (const client of data.clients.filter((c) => c.id !== 'chaos')) {
    const tr = element('tr');
    const select = element('input');
    select.type = 'checkbox';
    select.checked = selected.has(client.id);
    select.setAttribute('aria-label', `${client.id} auswählen`);
    select.addEventListener('change', () => {
      if (select.checked) {
        selected.add(client.id);
      } else {
        selected.delete(client.id);
      }
    });
    const cell = element('td');
    cell.append(select);
    tr.append(cell);
    for (const text of [
      client.id,
      client.reachable ? client.state : `Unbekannt · ${client.error}`,
      `${client.state === 'running' || client.state === 'stopping' ? 'Aktiv' : 'Zuletzt'}: ${client.profile?.name ?? '—'}`,
      client.runId ?? '—',
    ]) {
      tr.append(element('td', text));
    }
    const draftCell = element('td');
    const draftSelect = element('select');
    draftSelect.setAttribute(
      'aria-label',
      `${client.id} Profil für nächsten Start`,
    );
    for (const name of profileNames) {
      const option = element('option', name);
      option.value = name;
      draftSelect.append(option);
    }
    draftSelect.value = drafts.get(client.id);
    draftSelect.addEventListener('change', () =>
      drafts.set(client.id, draftSelect.value),
    );
    draftCell.append(draftSelect);
    tr.insertBefore(draftCell, tr.children[3]);
    const actions = element('td');
    const start = button('Start', () =>
      api(`/api/clients/${client.id}/start`, profile(drafts.get(client.id))),
    );
    start.disabled = acting || !client.reachable || client.state !== 'idle';
    actions.append(
      start,
      button('Stop', () => api(`/api/clients/${client.id}/stop`, {})),
    );
    tr.append(actions);
    rows.push(tr);
  }
  if (!document.activeElement?.closest('#clients select')) {
    $('clients').replaceChildren(...rows);
  }
  const chaos = data.clients.find((c) => c.id === 'chaos');
  $('chaos-state').textContent = chaos?.reachable
    ? `Zustand: ${chaos.state}`
    : 'Zustand unbekannt – keine bestätigte Entwarnung';
  const runs = data.tests.map((run) => {
    const row = element('div');
    row.className = 'run';
    row.append(
      element('code', run.id),
      element('strong', run.phase),
      element(
        'small',
        run.clients
          .map(
            (id) =>
              `${id}: ${(run.profiles?.[id] ?? run.profile)?.name ?? '—'} / ${(run.profiles?.[id] ?? run.profile)?.durationSeconds ?? '—'}s`,
          )
          .join(' · '),
      ),
    );
    if (run.error) {
      row.append(element('span', run.error));
    }
    if (
      ['running', 'starting', 'finalizing', 'stopping', 'unknown'].includes(
        run.phase,
      )
    ) {
      row.append(
        button('Lauf stoppen / abgleichen', () =>
          api('/api/tests/stop', { id: run.id }),
        ),
      );
    }
    if (run.deadline && run.phase === 'running') {
      row.append(
        element(
          'small',
          `Restzeit höchstens ${Math.max(0, Math.ceil((run.deadline - Date.now()) / 1000))}s · kein Erfolgsnachweis`,
        ),
      );
    }
    return row;
  });
  $('runs').replaceChildren(
    ...(runs.length ? runs : [element('p', 'Noch keine Tests gestartet.')]),
  );
  $('updated').textContent =
    `Abgefragt: ${new Date().toLocaleTimeString('de-DE')}`;
}
let refreshing;
function refresh() {
  if (refreshing) {
    return refreshing;
  }
  refreshing = (async () => {
    try {
      render(await api('/api/clients'));
    } catch (e) {
      showError(e);
      $('updated').textContent = 'Statusabfrage fehlgeschlagen';
    } finally {
      refreshing = undefined;
    }
  })();
  return refreshing;
}
async function act(action) {
  if (acting) {
    return;
  }
  acting = true;
  $('error').hidden = true;
  document.querySelectorAll('button').forEach((el) => {
    el.disabled = true;
  });
  try {
    await action();
  } catch (e) {
    showError(e);
  } finally {
    acting = false;
    await refresh();
    document.querySelectorAll('#settings button,#chaos-stop').forEach((el) => {
      el.disabled = false;
    });
    $('chaos-start').disabled = !$('chaos-confirm').checked;
  }
}
$('settings').addEventListener('submit', (event) => {
  event.preventDefault();
  act(() =>
    api('/api/tests', {
      clients: [...selected],
      profiles: drafts.plan(
        [...selected],
        $('duration').value,
        $('batch').value,
      ),
    }),
  );
});
$('select-all').addEventListener('change', (event) => {
  for (let i = 1; i <= 6; i++) {
    const id = `client-${i}`;
    if (event.target.checked) {
      selected.add(id);
    } else {
      selected.delete(id);
    }
  }
  refresh();
});
$('stop-all').addEventListener('click', () =>
  act(async () => {
    const failures = [];
    for (const id of Array.from({ length: 6 }, (_, i) => `client-${i + 1}`)) {
      try {
        await api(`/api/clients/${id}/stop`, {});
      } catch (e) {
        failures.push(e.message);
      }
    }
    if (failures.length) {
      throw new Error(failures.join('\n'));
    }
  }),
);
$('chaos-confirm').addEventListener('change', () => {
  $('chaos-start').disabled = acting || !$('chaos-confirm').checked;
});
$('chaos-start').addEventListener('click', () =>
  act(() =>
    api('/api/clients/chaos/start', {
      confirm: $('chaos-confirm').checked,
      profile: profile(),
    }),
  ),
);
$('chaos-stop').addEventListener('click', () =>
  act(() => api('/api/clients/chaos/stop', {})),
);
// Completion-scheduled polling: never overlap requests, including during controls.
async function poll() {
  if (!acting) {
    await refresh();
  }
  setTimeout(poll, 2500);
}
poll();
