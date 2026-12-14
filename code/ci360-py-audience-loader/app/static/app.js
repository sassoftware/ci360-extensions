const MAX_FILE_SIZE = 100 * 1024 * 1024;
const ACCEPTED_EXTENSIONS = new Set(['.csv', '.xlsx', '.txt', '.dat', '.tab']);
const DATA_TYPES = {
  character: 'Character', numerical: 'Numeric', date: 'Date',
  datetime: 'Datetime', logical: 'Logical'
};
const DATA_TYPE_SYMBOLS = {
  character: 'Aa', numerical: '#', date: 'D', datetime: 'DT', logical: '01'
};
const IDENTITY_TYPES = {
  subject_id: 'subject_id', subjectid: 'subject_id',
  login_id: 'login_id', loginid: 'login_id',
  customer_id: 'customer_id', customerid: 'customer_id'
};
const state = {
  tenant: null, ready: false, busy: false, source: null, draft: null,
  applied: null, selected: null, existingApplied: false,
  submissionAttempted: false, audiences: []
};
let messageTimer = null;
let activeAudienceEntry = null;
// Per-tab storage keeps each browser tab in its own independent session.
const tabStorage = () => {
  try {
    return window.sessionStorage;
  } catch {
    return null;
  }
};
let sessionToken = tabStorage()?.getItem('audience-loader-session-token') ?? null;
const element = id => document.getElementById(id);
const clone = value => structuredClone(value);
const escapeHtml = value => String(value ?? '').replace(/[&<>"']/g, character => ({
  '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
}[character]));
const tenantUrl = suffix => `/api/tenants/${encodeURIComponent(state.tenant)}${suffix}`;
const audienceUrl = id => `/audiences/${encodeURIComponent(id)}`;

async function api(url, options = {}) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 120000);
  try {
    const response = await fetch(url, {
      ...options, signal: controller.signal,
      headers: {
        'X-Requested-With': 'audience-loader',
        ...(sessionToken ? { 'X-Session-Token': sessionToken } : {}),
        ...(state.source ? { 'X-Upload-ID': state.source.upload_id } : {}),
        ...options.headers
      }
    });
    console.log(`${options.method || 'GET'} ${url.split('?')[0]}: HTTP ${response.status}`);
    let payload;
    try {
      payload = await response.json();
    } catch (error) {
      if (error.name === 'AbortError') throw error;
      const invalidResponse = new Error(`Server returned an invalid JSON response (HTTP ${response.status}).`);
      invalidResponse.status = response.status;
      throw invalidResponse;
    }
    if (!response.ok) {
      const error = new Error(payload.error || `Request failed (HTTP ${response.status}).`);
      error.status = response.status;
      error.validationErrors = payload.validation_errors || [];
      if (payload.audience_id) {
        error.message += ` Created audience ID: ${payload.audience_id}.`;
      }
      throw error;
    }
    return payload;
  } catch (error) {
    if (error.name === 'AbortError') {
      throw new Error('Request timed out. If an import was submitted, check CI360 before retrying.');
    }
    throw error;
  } finally {
    clearTimeout(timeout);
  }
}

function jsonRequest(method, body) {
  return { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) };
}

function showMessage(message, type = 'info', options = {}) {
  clearTimeout(messageTimer);
  element('app-message-text').textContent = message;
  element('app-message').className = `app-message ${type}`;
  element('app-message').hidden = false;
  element('restart-application-button').hidden = !options.showRestart;
  element('acknowledge-completion-button').hidden = !options.showAcknowledge;
  element('dismiss-message-button').hidden = type === 'loading';
  if (!options.persistent && !['loading', 'error'].includes(type)) {
    messageTimer = setTimeout(hideMessage, 5000);
  }
}

function hideMessage() {
  clearTimeout(messageTimer);
  element('app-message').hidden = true;
}

function reportTechnicalError(error, fallback) {
  console.log(error.message || fallback);
  showMessage(error.message || fallback, 'error', { showRestart: error.status === 401 });
}

function renderValidation(errors = []) {
  element('validation-panel').hidden = errors.length === 0;
  element('validation-errors').innerHTML = errors.map(error => `
    <div class="validation-error"><strong>${escapeHtml(error.column)}</strong>:
    ${escapeHtml(error.message || `Expected ${error.expected_type}`)}
    ${error.count ? `(${escapeHtml(error.count)} values)` : ''}
    ${error.examples?.length ? `Examples: ${escapeHtml(error.examples.join(', '))}` : ''}</div>
  `).join('');
}

function updateControls() {
  element('tenant-select').disabled = state.busy || !state.ready;
  element('data-file').disabled = state.busy || !state.ready || !state.tenant;
  const noFile = !state.source;
  for (const id of ['new-audience-button', 'existing-audience-button']) {
    element(id).disabled = state.busy || noFile;
  }
  const dirty = JSON.stringify(state.draft) !== JSON.stringify(state.applied);
  const revertSchema = state.source?.schema;
  element('apply-schema-button').disabled = state.busy || noFile
    || (state.applied && !dirty)
    || !state.draft?.identity_column || !state.draft?.identity_type?.trim();
  element('revert-schema-button').disabled = state.busy || !state.draft || !revertSchema
    || (!state.applied && JSON.stringify(state.draft) === JSON.stringify(revertSchema));
  element('create-audience-button').disabled = state.busy || state.submissionAttempted
    || !state.applied || dirty || !element('audience-name').value.trim();
  document.querySelectorAll(
    '#schema-table input, #schema-table select, #identity-column, #identity-type, '
    + '#audience-name, #audience-description, .back-to-destination-button, .choose-audience'
  ).forEach(control => {
    const identity = control.dataset.schemaColumn === state.draft?.identity_column;
    control.disabled = state.busy || (identity && control.closest('#schema-table') !== null)
      || control.dataset.unsupported === 'true'
      || (control.classList.contains('choose-audience') && state.submissionAttempted);
  });
}

async function action(message, operation) {
  if (state.busy) return;
  state.busy = true;
  updateControls();
  showMessage(message, 'loading');
  try {
    await operation();
  } catch (error) {
    if (error.validationErrors) renderValidation(error.validationErrors);
    reportTechnicalError(error, 'The operation failed.');
  } finally {
    state.busy = false;
    updateControls();
  }
}

function resetReview({ keepFile = false } = {}) {
  Object.assign(state, {
    source: null, draft: null, applied: null,
    selected: null, existingApplied: false,
    submissionAttempted: false
  });
  element('result-panel').hidden = true;
  if (!keepFile) element('data-file').value = '';
  element('audience-name').value = '';
  element('audience-description').value = '';
  renderValidation();
  updateControls();
}

function renderPreview(result) {
  element('result-panel').hidden = false;
  element('result-filename').textContent = state.source.filename;
  element('summary-stats').innerHTML = [
    ['Rows', result.row_count], ['Columns', result.column_count],
    ['File size', `${(state.source.file_size / 1024).toFixed(1)} KB`]
  ].map(([label, value]) => `<div class="summary-stat"><span class="label">${label}</span>
    <span class="value">${escapeHtml(value)}</span></div>`).join('');
  const columns = result.schema.columns;
  const schemaApplied = state.applied || state.existingApplied;
  element('preview-summary').textContent = `${result.preview.length} ${result.preview_is_sampled ? 'sampled ' : ''}rows`;
  document.querySelector('#preview-table thead').innerHTML = `<tr>${columns.map(column => {
    const identityType = schemaApplied && column.column_name === result.schema.identity_column
      ? ` (${escapeHtml(result.schema.identity_type)})` : '';
    const dataType = column.data_type || 'unknown';
    const indicator = schemaApplied
      ? `<span class="type-indicator" title="Data type: ${escapeHtml(DATA_TYPES[dataType] || 'Unknown')}"
        aria-label="Data type: ${escapeHtml(DATA_TYPES[dataType] || 'Unknown')}">
        ${escapeHtml(DATA_TYPE_SYMBOLS[dataType] || '?')}</span>`
      : '';
    return `<th><span class="preview-header">
      <span>${escapeHtml(column.column_name)}${identityType}</span>${indicator}
    </span></th>`;
  }).join('')}</tr>`;
  document.querySelector('#preview-table tbody').innerHTML = result.preview.map(row => `
    <tr>${columns.map(column => `<td>${escapeHtml(row[column.column_name] ?? '')}</td>`).join('')}</tr>
  `).join('');
  const excluded = result.excluded_columns || [];
  element('existing-schema-warning').hidden = excluded.length === 0;
  element('existing-schema-warning').textContent = `Extra source columns excluded: ${excluded.join(', ')}`;
  renderValidation(result.validation_errors);
}

function renderSchema() {
  const schema = state.draft;
  element('identity-type').value = schema.identity_type;
  element('identity-column').innerHTML = '<option value="">Select ID column...</option>'
    + schema.columns.map(column => `<option value="${escapeHtml(column.column_name)}"
      ${schema.identity_column === column.column_name ? 'selected' : ''}>
      ${escapeHtml(column.column_name)}</option>`).join('');
  document.querySelector('#schema-table tbody').innerHTML = schema.columns.map(column => `
    <tr><td>${escapeHtml(column.column_name)}</td><td>
      <select class="schema-select" data-schema-column="${escapeHtml(column.column_name)}"
        aria-label="Datatype for ${escapeHtml(column.column_name)}">
      ${Object.entries(DATA_TYPES).map(([type, label]) => `<option value="${type}"
        ${column.data_type === type ? 'selected' : ''}>${label}</option>`).join('')}</select>
    </td>${['is_email', 'is_phone'].map(property => `<td><input type="checkbox"
      class="schema-checkbox" data-schema-column="${escapeHtml(column.column_name)}"
      data-property="${property}" ${column[property] ? 'checked' : ''}
      aria-label="${property === 'is_email' ? 'Email' : 'Phone'} column ${escapeHtml(column.column_name)}"></td>`).join('')}</tr>
  `).join('');
  updateControls();
}

function inferNewAudienceIdentity(schema) {
  const candidates = schema.columns.filter(column => Object.hasOwn(
    IDENTITY_TYPES, column.column_name.toLowerCase()
  ));
  if (candidates.length !== 1) return;
  const identityColumn = candidates[0];
  schema.identity_column = identityColumn.column_name;
  schema.identity_type = IDENTITY_TYPES[identityColumn.column_name.toLowerCase()];
  Object.assign(identityColumn, { data_type: 'character', is_email: false, is_phone: false });
}

function showBranch(branch) {
  state.applied = null;
  state.existingApplied = false;
  state.selected = null;
  element('destination-section').hidden = branch !== null;
  element('new-audience-panel').hidden = branch !== 'new';
  element('existing-audience-panel').hidden = branch !== 'existing';
  if (state.source) renderPreview(state.source);
  else renderValidation();
  if (state.source) renderMatches();
  if (branch === 'new') {
    state.draft = clone(state.source.schema);
    inferNewAudienceIdentity(state.draft);
    element('audience-description').value ||= `Created from file '${state.source.filename}'.`;
    renderSchema();
  }
  updateControls();
}

function renderMatches() {
  const matches = state.source.audience_matches;
  const exact = matches.filter(match => !match.unsupported_reason
    && match.missing_columns.length === 0).length;
  element('existing-match-teaser').textContent = `${exact} exact column matches`;
  element('audience-match-summary').textContent = `${matches.length} file-upload audiences`;
  element('audience-matches').innerHTML = matches.map(match => {
    const unavailable = Boolean(match.unsupported_reason) || match.missing_columns.length > 0;
    const selected = state.existingApplied && state.selected?.audience_id === match.audience_id;
    const details = match.unsupported_reason
      || (match.missing_columns.length ? `Missing: ${match.missing_columns.join(', ')}`
        : match.extra_columns.length ? `Extra columns excluded: ${match.extra_columns.join(', ')}`
          : 'All required columns present');
    return `
    <article class="match-card"><div class="match-main">
      <span class="match-name">${escapeHtml(match.audience_name)}</span>
      <span class="match-meta">${escapeHtml(details)}</span>
    </div><button class="${selected ? 'primary-button' : 'secondary-button'} choose-audience" type="button"
      data-audience-id="${escapeHtml(match.audience_id)}"
      data-unsupported="${unavailable}"
      ${unavailable ? 'disabled' : ''}>${unavailable ? 'Unavailable' : selected ? 'Upload' : 'Apply schema'}</button></article>
  `;
  }).join('') || '<p>No file-upload audiences found.</p>';
}

function renderAudienceList() {
  hideAudienceTooltip();
  const count = element('tenant-audience-count');
  const list = element('audience-list');
  const countLabel = `${state.audiences.length} upload ${state.audiences.length === 1 ? 'audience' : 'audiences'}`;
  element('audience-list-heading').textContent = countLabel;
  count.hidden = !state.tenant;
  count.textContent = `${countLabel}.`;

  if (!state.tenant) {
    list.innerHTML = '<li class="audience-list-message">Select a tenant to load audiences.</li>';
    return;
  }
  if (!state.audiences.length) {
    list.innerHTML = '<li class="audience-list-message">No upload audiences found.</li>';
    return;
  }

  const audiences = [...state.audiences].sort((left, right) =>
    String(left.name || 'Unnamed audience').localeCompare(
      String(right.name || 'Unnamed audience'), undefined, { sensitivity: 'base' }
    )
  );
  list.innerHTML = audiences.map(audience => {
    const columnCount = Array.isArray(audience.dataItems) ? audience.dataItems.length : 'unavailable';
    const modifiedTime = Date.parse(audience.modifiedTimestamp);
    const modifiedDate = Number.isNaN(modifiedTime) ? 'unavailable'
      : new Date(modifiedTime).toISOString().slice(0, 10);
    const details = [
      `Columns: ${columnCount}`,
      `Modified date: ${modifiedDate}`,
      `Identity type: ${audience.identityType || 'unavailable'}`,
      `Identity column: ${audience.identityColumnName || 'unavailable'}`,
      `ID: ${audience.audienceId || 'unavailable'}`
    ].join('\n');
    return `<li class="audience-entry">
      <button class="audience-entry-trigger" type="button"
        aria-label="Show details for ${escapeHtml(audience.name || 'Unnamed audience')}" aria-expanded="false"
        aria-controls="audience-tooltip" aria-describedby="audience-tooltip"
        data-tooltip-details="${escapeHtml(details)}">
        <span class="audience-entry-name">${escapeHtml(audience.name || 'Unnamed audience')}</span>
      </button>
    </li>`;
  }).join('');
}

function showAudienceTooltip(entry) {
  const tooltip = element('audience-tooltip');
  const details = entry.dataset.tooltipDetails.split('\n');
  const name = entry.querySelector('.audience-entry-name').textContent;
  if (activeAudienceEntry && activeAudienceEntry !== entry) {
    activeAudienceEntry.setAttribute('aria-expanded', 'false');
  }
  activeAudienceEntry = entry;
  entry.setAttribute('aria-expanded', 'true');
  tooltip.innerHTML = `<strong class="audience-tooltip-name">${escapeHtml(name)}</strong>`
    + details.map(detail => `<span>${escapeHtml(detail)}</span>`).join('');
  tooltip.hidden = false;

  const row = entry.getBoundingClientRect();
  const card = tooltip.getBoundingClientRect();
  const margin = 8;
  const left = Math.max(margin, Math.min(row.left, window.innerWidth - card.width - margin));
  const below = row.bottom + margin;
  const top = below + card.height <= window.innerHeight - margin
    ? below : Math.max(margin, row.top - card.height - margin);
  tooltip.style.left = `${left}px`;
  tooltip.style.top = `${top}px`;
}

function hideAudienceTooltip() {
  activeAudienceEntry?.setAttribute('aria-expanded', 'false');
  activeAudienceEntry = null;
  element('audience-tooltip').hidden = true;
}

function toggleAudienceTooltip(entry) {
  if (activeAudienceEntry === entry) hideAudienceTooltip();
  else showAudienceTooltip(entry);
}

function setAudiencePanelVisibility(isVisible) {
  const toggle = element('tenant-audience-count');
  toggle.setAttribute('aria-expanded', String(isVisible));
  toggle.setAttribute('aria-label', `${isVisible ? 'Hide' : 'Show'} upload audiences`);
  toggle.title = `${isVisible ? 'Hide' : 'Show'} upload audiences`;
  element('audience-panel').hidden = !isVisible;
  document.querySelector('.app-shell').classList.toggle('audiences-open', isVisible);
  if (!isVisible) hideAudienceTooltip();
}

async function refreshAudiences() {
  element('audience-list').innerHTML = '<li class="audience-list-message">Loading upload audiences...</li>';
  try {
    state.audiences = await api(tenantUrl('/audiences?refresh=true'));
    renderAudienceList();
  } catch (error) {
    state.audiences = [];
    element('audience-list-heading').textContent = 'Upload audiences unavailable';
    element('tenant-audience-count').textContent = 'Upload audiences unavailable';
    element('audience-list').innerHTML = '<li class="audience-list-message">Unable to load upload audiences.</li>';
    throw error;
  }
}

async function selectTenant() {
  const key = element('tenant-select').value;
  await action('Selecting tenant and loading audiences...', async () => {
    state.ready = false;
    state.audiences = [];
    element('tenant-audience-count').textContent = 'Loading upload audiences...';
    element('tenant-audience-count').hidden = true;
    element('audience-list').innerHTML = '<li class="audience-list-message">Loading upload audiences...</li>';
    resetReview();
    await api('/api/session/tenant', jsonRequest('POST', { tenant_key: key }));
    state.tenant = key;
    await refreshAudiences();
    state.ready = true;
    hideMessage();
  });
  if (!state.ready) {
    // Keep tenant selection available after a connectivity failure.
    state.ready = true;
    state.tenant = null;
    updateControls();
  }
}

async function uploadFile() {
  const file = element('data-file').files[0];
  if (!file) return;
  const extension = file.name.slice(file.name.lastIndexOf('.')).toLowerCase();
  if (!ACCEPTED_EXTENSIONS.has(extension) || file.size > MAX_FILE_SIZE) {
    showMessage('Choose an XLSX, CSV, TXT, DAT, or TAB file no larger than 100 MB.', 'error');
    element('data-file').value = '';
    return;
  }
  await action(`Uploading and inspecting "${file.name}"...`, async () => {
    resetReview({ keepFile: true });
    const form = new FormData();
    form.append('file', file);
    const result = await api(tenantUrl('/upload'), { method: 'POST', body: form });
    state.source = result;
    renderMatches();
    showBranch(null);
    hideMessage();
  });
  if (!state.source) element('data-file').value = '';
}

async function applySchema() {
  await action('Applying schema...', async () => {
    state.applied = null;
    const result = await api(tenantUrl('/schema'), jsonRequest('POST', state.draft));
    state.applied = clone(result.schema);
    renderPreview(result);
    showMessage('Schema applied.', 'success');
  });
}

async function applyExisting(match) {
  await action(`Applying schema for "${match.audience_name}"...`, async () => {
    state.selected = match;
    state.existingApplied = false;
    renderPreview(state.source);
    renderMatches();
    updateControls();
    const result = await api(tenantUrl(`${audienceUrl(state.selected.audience_id)}/schema`),
      { method: 'POST' });
    state.existingApplied = true;
    renderPreview(result);
    renderMatches();
    showMessage('Schema applied. Review the preview before uploading replacement data.', 'success');
  });
}

async function poll(result) {
  const deadline = Date.now() + 60 * 60 * 1000;
  const ref = result.status_ref;
  while (Date.now() < deadline) {
    let status;
    try {
      status = await api(tenantUrl(`${audienceUrl(ref.audienceId)}/history/${encodeURIComponent(ref.historyId)}`));
    } catch (error) {
      if (error.status && error.status !== 502) throw error;
      console.log(`Status check failed: ${error.message}`);
      showMessage('Status check unavailable. Retrying in 5 seconds...', 'loading');
      await new Promise(resolve => setTimeout(resolve, 5000));
      continue;
    }
    showMessage(`CI360 status: ${status.ci360_processing_status}`, 'loading');
    if (status.normalized_processing_status === 'completed') {
      showMessage(`"${result.audience_name}": ${status.member_count ?? result.member_count} rows processed.`,
        'success', { persistent: true, showAcknowledge: true });
      return;
    }
    if (status.normalized_processing_status === 'failed') {
      throw new Error(status.message || 'CI360 processing failed.');
    }
    await new Promise(resolve => setTimeout(resolve, 5000));
  }
  throw new Error('Status polling timed out after one hour. Check the import in CI360.');
}

async function submit(created) {
  if (!created && !window.confirm(
    `Replace ALL existing data in "${state.selected.audience_name}" with this file? This is not an append.`
  )) return;
  await action(created ? 'Creating audience and submitting data...' : 'Replacing audience data...', async () => {
    state.submissionAttempted = true;
    const result = created
      ? await api(tenantUrl('/audiences'), jsonRequest('POST', {
        audience_name: element('audience-name').value.trim(),
        audience_description: element('audience-description').value.trim()
      }))
      : await api(tenantUrl(`${audienceUrl(state.selected.audience_id)}/data`),
        jsonRequest('PUT', { confirm_replace: true }));
    console.log(`Import submitted for audience ${result.audience_id}.`);
    let audienceRefreshError;
    if (created) {
      try {
        await refreshAudiences();
      } catch (error) {
        audienceRefreshError = error;
      }
    }
    let pollingError;
    try {
      await poll(result);
    } catch (error) {
      pollingError = error;
    }
    if (audienceRefreshError) {
      if (pollingError) console.log(`Audience list refresh failed: ${audienceRefreshError.message}`);
      else throw audienceRefreshError;
    }
    if (pollingError) throw pollingError;
  });
}

async function bootstrap() {
  element('dismiss-message-button').addEventListener('click', hideMessage);
  element('restart-application-button').addEventListener('click', () => location.reload());
  element('acknowledge-completion-button').addEventListener('click', () => { resetReview(); hideMessage(); });
  element('tenant-select').addEventListener('change', selectTenant);
  element('tenant-audience-count').addEventListener('click', () => {
    setAudiencePanelVisibility(element('audience-panel').hidden);
  });
  element('audience-close').addEventListener('click', () => setAudiencePanelVisibility(false));
  const audienceList = element('audience-list');
  audienceList.addEventListener('click', event => {
    const entry = event.target.closest('.audience-entry-trigger');
    if (entry) toggleAudienceTooltip(entry);
  });
  document.addEventListener('click', event => {
    if (activeAudienceEntry && !event.target.closest?.('.audience-entry-trigger')) {
      hideAudienceTooltip();
    }
  });
  audienceList.addEventListener('focusout', event => {
    const entry = event.target.closest('.audience-entry-trigger');
    if (entry && activeAudienceEntry === entry && !entry.contains(event.relatedTarget)) {
      hideAudienceTooltip();
    }
  });
  audienceList.addEventListener('scroll', hideAudienceTooltip);
  document.addEventListener('keydown', event => {
    if (event.key === 'Escape' && activeAudienceEntry) {
      const entry = activeAudienceEntry;
      hideAudienceTooltip();
      entry.focus();
    }
  });
  element('data-file').addEventListener('change', uploadFile);
  element('new-audience-button').addEventListener('click', () => showBranch('new'));
  element('existing-audience-button').addEventListener('click', () => showBranch('existing'));
  document.querySelectorAll('.back-to-destination-button').forEach(button => {
    button.addEventListener('click', () => showBranch(null));
  });
  element('identity-column').addEventListener('change', event => {
    state.draft.identity_column = event.target.value || null;
    const column = state.draft.columns.find(item => item.column_name === state.draft.identity_column);
    if (column) Object.assign(column, { data_type: 'character', is_email: false, is_phone: false });
    renderSchema();
  });
  element('identity-type').addEventListener('change', event => {
    state.draft.identity_type = event.target.value;
    updateControls();
  });
  element('schema-table').addEventListener('change', event => {
    const column = state.draft.columns.find(item => item.column_name === event.target.dataset.schemaColumn);
    if (!column) return;
    const property = event.target.dataset.property;
    if (property) {
      state.draft.columns.forEach(item => {
        if (item !== column && event.target.checked) item[property] = false;
      });
      column[property] = event.target.checked;
      if (event.target.checked) {
        column[property === 'is_email' ? 'is_phone' : 'is_email'] = false;
        column.data_type = 'character';
      }
    } else {
      column.data_type = event.target.value;
    }
    renderSchema();
  });
  element('apply-schema-button').addEventListener('click', applySchema);
  element('revert-schema-button').addEventListener('click', () => {
    state.draft = clone(state.source.schema);
    state.applied = null;
    renderPreview(state.source);
    renderSchema();
  });
  element('audience-name').addEventListener('input', updateControls);
  element('create-audience-button').addEventListener('click', () => submit(true));
  element('audience-matches').addEventListener('click', event => {
    const button = event.target.closest('.choose-audience');
    if (!button || button.disabled) return;
    const match = state.source.audience_matches.find(item => item.audience_id === button.dataset.audienceId);
    if (state.existingApplied && state.selected?.audience_id === match.audience_id) submit(false);
    else applyExisting(match);
  });
  await action('Preparing audience loader...', async () => {
    const profiles = await api('/api/tenants');
    const session = await api('/api/session', { method: 'POST' });
    sessionToken = session.session_token;
    tabStorage()?.setItem('audience-loader-session-token', sessionToken);
    element('tenant-select').innerHTML = profiles.map(profile => `
      <option value="${escapeHtml(profile.key)}">${escapeHtml(profile.display_name)}</option>`).join('');
    element('tenant-select').value = profiles.some(profile => profile.key === session.tenant_key)
      ? session.tenant_key : profiles[0].key;
    const singleTenant = profiles.length === 1;
    element('tenant-select').hidden = singleTenant;
    element('tenant-select-label').hidden = singleTenant;
    element('tenant-name').hidden = !singleTenant;
    element('tenant-name').textContent = singleTenant ? profiles[0].display_name : '';
    state.ready = true;
  });
  if (state.ready) await selectTenant();
}

document.addEventListener('DOMContentLoaded', bootstrap);
