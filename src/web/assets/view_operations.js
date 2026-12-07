(function () {
  'use strict';

  var views = (window.__FP_VIEWS = window.__FP_VIEWS || {});
  views.operations = function (ctx) {
    var t = ctx.t;
    var esc = ctx.esc;
    var enc = ctx.enc;
    var api = ctx.api;
    var apiRoot = '/_api/v1';

    function label(key, vars) { return esc(t(key, vars)); }
    function field(name, key, control) {
      return '<label class="field"><span>' + label(key) + '</span>' +
        control.replace('%name%', name) + '</label>';
    }
    function input(name, key, attrs) {
      return field(name, key, '<input name="%name%" ' + (attrs || '') + '>');
    }
    function select(name, key, options) {
      return field(name, key, '<select name="%name%">' + options.map(function (option) {
        return '<option value="' + esc(option[0]) + '">' + esc(option[1]) + '</option>';
      }).join('') + '</select>');
    }
    function submit(key) {
      return '<button class="btn btn-primary" type="submit">' + label(key) + '</button>';
    }
    function section(key, body, actions) {
      return '<section class="panel"><div class="panel-header"><h3 class="panel-title">' +
        label(key) + '</h3>' + (actions || '') + '</div><div class="panel-body stack gap-md">' + body +
        '</div></section>';
    }
    function table(headers, rows) {
      if (!rows.length) return '<div class="empty-state">' + label('advanced.empty') + '</div>';
      return '<div class="table-wrap"><table class="data-table"><thead><tr>' + headers.map(function (key) {
        return '<th scope="col">' + label(key) + '</th>';
      }).join('') + '</tr></thead><tbody>' + rows.map(function (row) {
        return '<tr>' + row.map(function (cell) { return '<td>' + cell + '</td>'; }).join('') + '</tr>';
      }).join('') + '</tbody></table></div>';
    }
    function data(value) {
      return '<pre class="code-block operations-result">' + esc(JSON.stringify(value, null, 2)) + '</pre>';
    }
    function error(target, err) {
      if (target.isConnected) target.innerHTML = '<div role="alert" class="alert alert-error">' + esc(err.message) + '</div>';
    }
    function result(target, html) {
      if (target.isConnected) target.innerHTML = html;
    }
    function bindForm(root, selector, action) {
      var form = root.querySelector(selector);
      ctx.withSubmitLock(form, async function (event) {
        var output = form.querySelector('[data-result]');
        try {
          await action(form.elements, output, form, event);
        } catch (err) {
          if (output) error(output, err);
          else ctx.toast(err.message, 'error');
        }
      });
    }
    function post(path, json) { return api(path, { method: 'POST', json: json || {} }); }
    function timeMs(value) { return value == null ? '—' : ctx.formatTime(value / 1000); }
    function enabled(value) { return label(value ? 'advanced.enabled' : 'advanced.disabled'); }
    function refreshButton() {
      return '<button data-refresh class="btn btn-sm" type="button">' + label('advanced.refresh') + '</button>';
    }
    function confirm(key, vars, action) {
      ctx.confirmAction(t(key, vars), async function () {
        try { await action(); } catch (err) { ctx.toast(err.message, 'error'); }
      });
    }

    async function queueGroups(root, queue, readable, writable) {
      var path = apiRoot + '/queues/' + enc(queue.name) + '/groups';
      var numbers = [
        ['max_concurrency', 'queues.maxConcurrency'], ['batch_size', 'queues.batchSize'],
        ['lease_secs', 'queues.leaseSecs'], ['max_attempts', 'queues.maxAttempts']
      ];
      root.innerHTML = section('advanced.consumerGroups',
        '<div data-results aria-live="polite"></div>' + (writable ? '<form data-group class="form-grid">' +
          input('groupName', 'common.name', 'required') +
          field('project', 'queues.consumerProject', '<select name="%name%">' +
            ctx.renderProjectSelectOptions('', true) + '</select>') +
          numbers.map(function (item) { return input(item[0], item[1], 'type="number" min="1"'); }).join('') +
          '<div>' + submit('advanced.addGroup') + '</div></form>' : ''), readable ? refreshButton() : '');
      var output = root.querySelector('[data-results]');
      var refresh = root.querySelector('[data-refresh]');
      async function load() {
        refresh.disabled = true;
        try {
          var groups = await api(path);
          if (!output.isConnected) return;
          output.innerHTML = table(['common.name', 'queues.consumerProject'].concat(numbers.map(function (item) {
            return item[1];
          }), writable ? ['common.actions'] : []), groups.map(function (group, index) {
            return [esc(group.name), esc(group.consumer_project_id ? ctx.projectNameById(group.consumer_project_id) : '—')]
              .concat(numbers.map(function (item) { return esc(group[item[0]] ?? '—'); }),
                writable ? ['<button type="button" class="btn btn-danger btn-sm" data-delete-group="' + index +
                  '">' + label('common.delete') + '</button>'] : []);
          }));
          output.querySelectorAll('[data-delete-group]').forEach(function (button) {
            button.onclick = function () {
              var group = groups[Number(button.dataset.deleteGroup)];
              confirm('advanced.deleteGroup', { name: group.name }, async function () {
                await api(path + '/' + enc(group.name), { method: 'DELETE' });
                await load();
              });
            };
          });
        } catch (err) { error(output, err); }
        finally { refresh.disabled = false; }
      }
      if (readable) refresh.onclick = load;
      if (writable) bindForm(root, '[data-group]', async function (fields, _, form) {
        var body = { name: fields.groupName.value.trim(), consumer_project_id: fields.project.value || null };
        numbers.forEach(function (item) {
          if (fields[item[0]].value) body[item[0]] = fields[item[0]].valueAsNumber;
        });
        await post(path, body);
        form.reset();
        if (!readable) result(output, '<p role="status">' + esc(body.name) + '</p>');
        if (readable) await load();
      });
      if (readable) await load();
    }

    function dbOutbox(root, db, writable) {
      var path = apiRoot + '/dbs/' + enc(db.id) + '/outbox';
      var writeForm = '<details><summary>' + label('advanced.outboxExecute') + '</summary>' +
        '<form data-execute class="stack gap-md">' +
        field('statements', 'advanced.outboxStatements', '<textarea class="mono" name="%name%" rows="4" placeholder=\'[{"sql":"UPDATE …","params":[]}]\'>[]</textarea>') +
        field('events', 'advanced.outboxEvents', '<textarea class="mono" name="%name%" rows="4" placeholder=\'[{"queue":"jobs","payload":{},"ordering_key":"tenant"}]\' required></textarea>') +
        '<div>' + submit('advanced.outboxExecute') + '</div><div data-result aria-live="polite"></div></form></details>';
      root.innerHTML = section('advanced.outbox',
        '<form data-list class="form-grid">' +
        select('status', 'advanced.status', [['', t('advanced.all')], ['pending', 'pending'], ['published', 'published'], ['failed', 'failed']]) +
        input('limit', 'advanced.resultLimit', 'type="number" min="1" max="500" value="100" required') +
        '<div>' + submit('advanced.refresh') + '</div><div class="span-2" data-result aria-live="polite"></div></form>' +
        (writable ? '<form data-relay class="form-grid">' +
          input('limit', 'advanced.relayLimit', 'type="number" min="1" max="500" value="100" required') +
          '<div>' + submit('advanced.relay') + '</div><div class="span-2" data-result aria-live="polite"></div></form>' + writeForm : ''));
      var list = root.querySelector('[data-list]');
      bindForm(root, '[data-list]', async function (fields, output) {
        var query = new URLSearchParams({ limit: fields.limit.value });
        if (fields.status.value) query.set('status', fields.status.value);
        var rows = await api(path + '?' + query);
        result(output, table(['queues.jobId', 'advanced.queue', 'advanced.status', 'advanced.orderingKey', 'queues.attempts', 'queues.lastError', 'queues.payload'],
          rows.map(function (row) {
            return [esc(row.id), esc(row.queue), esc(row.status), esc(row.ordering_key || '—'),
              esc(row.attempts), esc(row.last_error || '—'), '<details><summary>' + label('common.view') +
              '</summary>' + data(row.payload) + '</details>'];
          })));
      });
      bindForm(root, '[data-relay]', async function (fields, output) {
        result(output, data(await post(path + '/relay', { limit: fields.limit.valueAsNumber })));
        if (list.isConnected) list.requestSubmit();
      });
      bindForm(root, '[data-execute]', async function (fields, output) {
        var statements = JSON.parse(fields.statements.value || '[]');
        var events = JSON.parse(fields.events.value);
        if (!Array.isArray(statements) || !Array.isArray(events)) throw new Error(t('advanced.expectedArrays'));
        result(output, data(await post(path + '/execute', { statements: statements, events: events })));
        if (list.isConnected) list.requestSubmit();
      });
      list.requestSubmit();
    }

    function projectRealtime(root, project, canSendActor, canBroadcast) {
      var actorPath = apiRoot + '/apps/' + enc(project.id) + '/actors/';
      var actorForm = '<form data-actor class="form-grid">' +
        input('actorClass', 'advanced.actorClass', 'required') + input('actorId', 'advanced.actorId', 'required') +
        (canSendActor ? input('kind', 'advanced.messageKind', 'value="message" required') +
          select('environment', 'advanced.targetEnvironment', [['prod', t('advanced.production')], ['preview', t('advanced.preview')]]) +
          field('payload', 'queues.payload', '<textarea name="%name%" rows="3"></textarea>') : '') +
        '<div><button name="operation" value="inspect" type="submit" class="btn">' + label('advanced.inspectActor') +
        '</button> ' + (canSendActor ? '<button name="operation" value="send" type="submit" class="btn btn-primary">' + label('advanced.send') + '</button>' : '') +
        '</div><div data-result class="span-2" aria-live="polite"></div></form>';
      var wsForm = canBroadcast ? '<form data-ws-send class="form-grid">' +
        select('targetType', 'advanced.wsTarget', [['room', t('advanced.room')], ['tag', t('advanced.tag')], ['conn_id', t('advanced.connectionId')]]) +
        input('target', 'advanced.targetValue', 'required') +
        field('message', 'advanced.message', '<textarea name="%name%" rows="3" required></textarea>') +
        '<div>' + submit('advanced.send') + '</div><div data-result class="span-2" aria-live="polite"></div></form>' : '';
      root.innerHTML = section('advanced.actors', '<div data-actor-stats aria-live="polite"></div>' + actorForm, refreshButton()) +
        section('advanced.websockets', '<div data-ws-stats aria-live="polite"></div>' + wsForm, refreshButton());
      var actorStats = root.querySelector('[data-actor-stats]');
      var wsStats = root.querySelector('[data-ws-stats]');
      var refresh = root.querySelectorAll('[data-refresh]');
      async function refreshActors() {
        refresh[0].disabled = true;
        try {
          var stats = await api(actorPath + 'stats');
          result(actorStats, '<dl class="operations-metrics">' + [
            ['advanced.activeActors', stats.active_actors], ['advanced.messages', stats.total_messages],
            ['advanced.alarms', stats.total_alarms], ['advanced.idleHibernations', stats.hibernations_idle],
            ['advanced.memoryHibernations', stats.hibernations_lru], ['advanced.rehydrations', stats.rehydrations]
          ].map(function (item) { return '<div><dt>' + label(item[0]) + '</dt><dd>' + esc(item[1]) + '</dd></div>'; }).join('') +
          '</dl>' + table(['advanced.actorClass', 'advanced.actorId', 'advanced.messages', 'advanced.lastUsed', 'common.actions'],
            stats.actors.map(function (actor, index) {
              return [esc(actor.actor_class), esc(actor.actor_id), esc(actor.messages_processed), esc(timeMs(actor.last_used_ms)),
                '<button type="button" data-actor-row="' + index + '" class="btn btn-sm">' + label('advanced.inspectActor') + '</button>'];
            })));
          actorStats.querySelectorAll('[data-actor-row]').forEach(function (button) {
            button.onclick = function () {
              var actor = stats.actors[Number(button.dataset.actorRow)];
              var form = root.querySelector('[data-actor]');
              form.elements.actorClass.value = actor.actor_class;
              form.elements.actorId.value = actor.actor_id;
              form.requestSubmit(form.querySelector('[value="inspect"]'));
            };
          });
        } catch (err) { error(actorStats, err); }
        finally { refresh[0].disabled = false; }
      }
      async function refreshSockets() {
        refresh[1].disabled = true;
        try {
          var stats = await api(apiRoot + '/ws/stats?project_id=' + enc(project.id));
          result(wsStats, table(['advanced.connections', 'advanced.rooms', 'advanced.tags', 'advanced.activeWasmNode'],
            [[esc(stats.project_sockets ?? 0), esc(stats.project_rooms ?? 0), esc(stats.project_tags ?? 0), esc(stats.active_wasm_invocations)]]));
        } catch (err) { error(wsStats, err); }
        finally { refresh[1].disabled = false; }
      }
      refresh[0].onclick = refreshActors;
      refresh[1].onclick = refreshSockets;
      bindForm(root, '[data-actor]', async function (fields, output, form, event) {
        var path = actorPath + enc(fields.actorClass.value.trim()) + '/' + enc(fields.actorId.value.trim());
        if (event.submitter && event.submitter.value === 'send') {
          result(output, data(await post(path + '/send', {
            kind: fields.kind.value.trim(), payload: fields.payload.value, target_env: fields.environment.value
          })));
          if (form.isConnected) await refreshActors();
        } else {
          var state = await api(path + '/state');
          result(output, '<p>' + label(state.active ? 'advanced.actorActive' : 'advanced.actorInactive') +
            ' · ' + label('advanced.nextAlarm') + ' ' + esc(timeMs(state.alarm_ms)) + '</p>' +
            table(['advanced.key', 'advanced.value', 'advanced.lastUsed'], state.kv.map(function (entry) {
              return [esc(entry.key), '<pre class="code-block operations-result">' +
                esc(entry.value_utf8 ?? ('Base64: ' + entry.value_base64)) + '</pre>', esc(ctx.formatTime(entry.updated_at))];
            })));
        }
      });
      bindForm(root, '[data-ws-send]', async function (fields, output) {
        var body = { project_id: project.id, message: fields.message.value };
        body[fields.targetType.value] = fields.target.value.trim();
        var sent = await post(apiRoot + '/ws/broadcast', body);
        result(output, '<p>' + label('advanced.delivered', { count: sent.delivered }) + '</p>');
      });
      refreshActors();
      refreshSockets();
    }

    function recovery(root) {
      root.innerHTML = '<div data-offsite></div><div data-pitr></div>';
      offsite(root.querySelector('[data-offsite]'));
      pitr(root.querySelector('[data-pitr]'));
    }

    async function offsite(root) {
      var path = apiRoot + '/backups/offsite';
      root.innerHTML = section('advanced.offsite', '<div data-content aria-live="polite"></div>', refreshButton());
      var body = root.querySelector('[data-content]');
      var refresh = root.querySelector('[data-refresh]');
      async function load() {
        refresh.disabled = true;
        try {
          var status = await api(path + '/status');
          if (!body.isConnected) return;
          if (!status.enabled) {
            body.innerHTML = '<p>' + label('advanced.offsiteDisabled') + '</p>';
            return;
          }
          body.innerHTML = '<p>' + esc([status.bucket, status.prefix].filter(Boolean).join('/')) + '</p>' +
            '<form data-sync class="form-grid">' + input('backupLabel', 'ops.backupLabel') +
            select('snapshot', 'advanced.sourceSnapshot', [['', t('advanced.newSnapshot')]]) +
            '<div>' + submit('advanced.sync') + '</div></form>' +
            '<div data-feedback aria-live="polite"></div><div data-backups aria-live="polite"></div>';
          var form = body.querySelector('[data-sync]');
          var feedback = body.querySelector('[data-feedback]');
          var backups = body.querySelector('[data-backups]');
          bindForm(body, '[data-sync]', async function (fields) {
            try {
              var report = await post(path + '/sync', {
                label: fields.backupLabel.value.trim() || null, local_backup: fields.snapshot.value || null
              });
              if (feedback.isConnected) await load();
              ctx.toast(t('advanced.synced', { name: report.backup_id }), 'success');
            } catch (err) { error(feedback, err); }
          });
          await Promise.all([
            api(apiRoot + '/backups').then(function (snapshots) {
              snapshots.forEach(function (snapshot) {
                form.elements.snapshot.add(new Option(snapshot.name, snapshot.name));
              });
            }).catch(function (err) { error(feedback, err); }),
            api(path).then(function (list) {
              result(backups, table(['common.name', 'common.createdAt', 'advanced.files', 'ops.size', 'common.actions'], list.map(function (item, index) {
                return [esc(item.backup_id), esc(timeMs(item.created_at_ms)), esc(item.file_count), esc(ctx.formatBytes(item.total_bytes)),
                  '<button data-restore="' + index + '" class="btn btn-sm" type="button">' + label('advanced.stageRestore') + '</button>'];
              })));
              backups.querySelectorAll('[data-restore]').forEach(function (button) {
                button.onclick = function () {
                  var item = list[Number(button.dataset.restore)];
                  confirm('advanced.confirmOffsiteRestore', { name: item.backup_id }, async function () {
                    button.disabled = true;
                    try {
                      var restored = await post(path + '/restore', { backup_id: item.backup_id, restart: false });
                      result(feedback, '<p role="status">' + label('advanced.staged') + '</p>' + data(restored));
                      ctx.toast(t('advanced.staged'), 'success');
                    } finally { button.disabled = false; }
                  });
                };
              });
            }).catch(function (err) { error(backups, err); })
          ]);
        } catch (err) { error(body, err); }
        finally { refresh.disabled = false; }
      }
      refresh.onclick = load;
      await load();
    }

    function pitr(root) {
      var path = apiRoot + '/backups/pitr';
      root.innerHTML = section('advanced.pitr', '<div data-content aria-live="polite"></div>', refreshButton());
      var body = root.querySelector('[data-content]');
      var refresh = root.querySelector('[data-refresh]');
      async function load() {
        refresh.disabled = true;
        try {
          var status = await api(path + '/status');
          if (!body.isConnected) return;
          var previous = body.querySelector('[name="database"]');
          var selected = previous ? previous.value : '';
          var databases = status.databases.filter(function (db) { return db.earliest_ts_ms != null; });
          body.innerHTML = '<p>' + label(status.enabled ? 'advanced.pitrSchedule' : 'advanced.pitrDisabled', {
            interval: status.interval_secs, retention: status.retention_hours
          }) + '</p>' +
            (status.enabled ? '<form data-archive>' + submit('advanced.archive') + '</form>' : '') +
            '<div data-archive-result aria-live="polite"></div>' +
            (databases.length ? '<form data-pitr-restore class="form-grid">' +
              select('database', 'advanced.database', databases.map(function (db) { return [db.db_key, db.db_key]; })) +
              select('point', 'advanced.recoveryPoint', [['', t('advanced.customTime')]]) +
              input('targetTime', 'advanced.localTime', 'type="datetime-local" step="0.001" required') +
              select('mode', 'advanced.restoreMode', [['export', t('advanced.exportRestore')], ['stage', t('advanced.stageRestore')]]) +
              '<div>' + submit('advanced.restore') + '</div><div class="span-2" data-result aria-live="polite"></div></form>' :
              '<div class="empty-state">' + label('advanced.noRecoveryPoints') + '</div>');
          bindForm(body, '[data-archive]', async function () {
            try {
              var report = await post(path + '/archive');
              if (!body.isConnected) return;
              await load();
              result(body.querySelector('[data-archive-result]'), data(report));
            } catch (err) { error(body.querySelector('[data-archive-result]'), err); }
          });
          if (!databases.length) return;
          var form = body.querySelector('[data-pitr-restore]');
          var fields = form.elements;
          var output = form.querySelector('[data-result]');
          if (databases.some(function (db) { return db.db_key === selected; })) fields.database.value = selected;
          function setTimestamp(ms) {
            var date = new Date(ms);
            fields.targetTime.value = new Date(ms - date.getTimezoneOffset() * 60000).toISOString().slice(0, -1);
          }
          async function loadPoints() {
            var dbKey = fields.database.value;
            var db = databases.find(function (entry) { return entry.db_key === dbKey; });
            fields.point.replaceChildren(new Option(t('advanced.customTime'), ''));
            output.replaceChildren();
            setTimestamp(db.latest_ts_ms ?? db.earliest_ts_ms);
            try {
              var points = await api(path + '/points?db_key=' + enc(dbKey));
              if (!form.isConnected || fields.database.value !== dbKey) return;
              points.slice().sort(function (a, b) { return b.ts_ms - a.ts_ms; }).forEach(function (point) {
                fields.point.add(new Option(timeMs(point.ts_ms) + ' · ' + point.kind, point.ts_ms));
              });
            } catch (err) {
              if (fields.database.value === dbKey) error(output, err);
            }
          }
          fields.database.onchange = loadPoints;
          fields.point.onchange = function () {
            if (fields.point.value) setTimestamp(Number(fields.point.value));
          };
          fields.targetTime.oninput = function () { fields.point.value = ''; };
          bindForm(body, '[data-pitr-restore]', async function () {
            var timestamp = fields.point.value ? Number(fields.point.value) : new Date(fields.targetTime.value).getTime();
            if (!Number.isSafeInteger(timestamp)) throw new Error(t('advanced.invalidTimestamp'));
            var payload = { db_key: fields.database.value, target_ts_ms: timestamp, stage_pending: fields.mode.value === 'stage', restart: false };
            async function restore() {
              var report = await post(path + '/restore', payload);
              result(output, '<p role="status">' + label(report.stage_pending ? 'advanced.staged' : 'advanced.exported') + '</p>' + data(report.restored));
            }
            if (payload.stage_pending) {
              confirm('advanced.confirmPitrRestore', { name: payload.db_key, time: timeMs(timestamp) }, restore);
            } else {
              await restore();
            }
          });
          await loadPoints();
        } catch (err) { error(body, err); }
        finally { refresh.disabled = false; }
      }
      refresh.onclick = load;
      load();
    }

    function settings(root) {
      root.innerHTML = '<div data-features></div>' + (ctx.isAdmin() ? '<div data-s3></div>' : '');
      startupOptions(root.querySelector('[data-features]'));
      if (ctx.isAdmin()) s3Credentials(root.querySelector('[data-s3]'));
    }

    function startupOptions(root) {
      root.innerHTML = section('advanced.startup', '<p class="muted">' + label('advanced.startupApply') +
        '</p><div data-options></div><div data-feedback aria-live="polite"></div>', refreshButton());
      var path = apiRoot + '/runtime/features';
      var output = root.querySelector('[data-options]');
      var feedback = root.querySelector('[data-feedback]');
      var refresh = root.querySelector('[data-refresh]');

      function toggle(name, key) {
        return select(name, key, [['', t('advanced.inheritStartup')], ['true', t('advanced.enabled')], ['false', t('advanced.disabled')]]);
      }

      async function load() {
        refresh.disabled = true;
        try {
          var cfg = await api(path);
          if (!output.isConnected) return;
          var rows = [
            ['OTLP', enabled(cfg.otlp_enabled)],
            ['Redis RESP', cfg.redis_bind ? esc(cfg.redis_bind + ' · ' + cfg.redis_default_ns) : enabled(false)],
            ['S3 / SigV4', cfg.s3_bind ? esc(cfg.s3_bind) : enabled(false)],
            [t('nav.blobs'), esc(cfg.blob_backend)],
            [t('advanced.quantization'), esc(cfg.search_vector_quantization)],
            [t('advanced.offsite'), enabled(cfg.offsite_enabled)],
            [t('advanced.pitr'), enabled(cfg.pitr_enabled) + ' · ' + label('advanced.pitrSchedule', {
              interval: cfg.pitr_interval_secs, retention: cfg.pitr_retention_hours
            })]
          ];
          output.innerHTML = table(['advanced.feature', 'advanced.effectiveValue'], rows.map(function (row) {
            return [esc(row[0]), row[1]];
          })) + (cfg.restart_required ? '<p class="alert alert-info">' + label('advanced.restartToApply') + '</p>' : '');
          if (!ctx.isAdmin()) return;

          output.insertAdjacentHTML('beforeend', '<form data-startup class="form-grid">' +
            select('search_vector_quantization', 'advanced.quantization', [
              ['', t('advanced.inheritStartup')], ['int8', 'int8'], ['binary', 'binary'], ['float32', 'float32']
            ]) +
            toggle('pitr_enabled', 'advanced.pitr') +
            input('pitr_interval_secs', 'advanced.pitrInterval', 'type="number" min="1" max="86400" placeholder="' + cfg.pitr_interval_secs + '"') +
            input('pitr_retention_hours', 'advanced.pitrRetention', 'type="number" min="1" max="87600" placeholder="' + cfg.pitr_retention_hours + '"') +
            input('redis_bind', 'advanced.redisBind', 'placeholder="127.0.0.1:6379"') +
            input('redis_default_ns', 'advanced.redisNamespace', 'maxlength="128" placeholder="' + esc(cfg.redis_default_ns) + '"') +
            input('s3_bind', 'advanced.s3Bind', 'placeholder="127.0.0.1:9000"') +
            (cfg.otlp_configured ? toggle('otlp_enabled', 'advanced.otlp') : '') +
            (cfg.offsite_configured ? toggle('offsite_enabled', 'advanced.offsite') : '') +
            '<p class="muted span-2">' + label('advanced.listenerHelp') + '</p>' +
            '<div>' + submit('common.save') + '</div></form>' +
            '<p class="muted">' + label('advanced.operatorStorage') + '</p>');
          var form = output.querySelector('[data-startup]');
          Array.from(form.elements).forEach(function (control) {
            if (control.name && cfg.pending[control.name] != null) {
              control.value = String(cfg.pending[control.name]);
            }
          });
          bindForm(output, '[data-startup]', async function (fields, _, form) {
            var pending = Object.assign({}, cfg.pending);
            Array.from(form.elements).forEach(function (control) {
              if (!control.name) return;
              var value = control.value.trim();
              if (value === '') pending[control.name] = null;
              else if (control.type === 'number') pending[control.name] = control.valueAsNumber;
              else if (control.name.endsWith('_enabled')) pending[control.name] = value === 'true';
              else pending[control.name] = value;
            });
            try {
              await api(path, { method: 'PUT', json: pending });
              if (!feedback.isConnected) return;
              result(feedback, '<p role="status">' + label('settings.saved') + '</p>');
              await load();
            } catch (err) { error(feedback, err); }
          });
        } catch (err) { error(output, err); }
        finally { refresh.disabled = false; }
      }
      refresh.onclick = function () {
        feedback.replaceChildren();
        load();
      };
      load();
    }

    function s3Credentials(root) {
      var path = apiRoot + '/s3/credentials';
      root.innerHTML = section('advanced.s3Credentials', '<div data-credentials aria-live="polite"></div>',
        '<div class="row">' + refreshButton() + '<button data-create type="button" class="btn btn-primary btn-sm">' +
        label('common.create') + '</button></div>');
      var output = root.querySelector('[data-credentials]');
      var refresh = root.querySelector('[data-refresh]');
      async function load() {
        refresh.disabled = true;
        try {
          var credentials = await api(path);
          result(output, table(['common.name', 'advanced.accessKey', 'tokens.scope', 'common.expiresAt', 'advanced.status', 'common.actions'],
            credentials.map(function (cred, index) {
              return [esc(cred.name), '<code>' + esc(cred.access_key) + '</code>', '<code>' + esc(cred.scope) + '</code>',
                esc(cred.expires_at ? ctx.formatTime(cred.expires_at) : t('common.never')), enabled(cred.enabled),
                '<div class="row"><button type="button" class="btn btn-sm" data-edit="' + index + '">' + label('common.edit') +
                '</button><button type="button" class="btn btn-danger btn-sm" data-revoke="' + index + '">' +
                label('tokens.revoke') + '</button></div>'];
            })));
          output.querySelectorAll('[data-edit]').forEach(function (button) {
            button.onclick = function () { edit(credentials[Number(button.dataset.edit)]); };
          });
          output.querySelectorAll('[data-revoke]').forEach(function (button) {
            button.onclick = function () {
              var credential = credentials[Number(button.dataset.revoke)];
              confirm('advanced.revokeS3', { name: credential.name }, async function () {
                await api(path + '/' + enc(credential.id), { method: 'DELETE' });
                await load();
              });
            };
          });
        } catch (err) { error(output, err); }
        finally { refresh.disabled = false; }
      }
      function edit(credential) {
        ctx.openModal({
          title: t('advanced.s3Credentials') + ' · ' + t(credential ? 'common.edit' : 'common.create'),
          body: '<form id="s3-credential-form" class="stack gap-md">' +
            input('credentialName', 'common.name', 'required value="' + esc(credential ? credential.name : '') + '"') +
            input('scope', 'tokens.scope', 'required placeholder="blob:bucket:read" value="' + esc(credential ? credential.scope : '') + '"') +
            '<p class="muted text-xs">' + label('advanced.s3ScopeHelp') + '</p>' +
            input('expiry', 'tokens.expiresDays', 'type="number" min="1" max="36500"') +
            '<label class="checkbox-row"><input type="checkbox" name="enabled"' + (!credential || credential.enabled ? ' checked' : '') +
            '> ' + label('advanced.enabled') + '</label>' +
            (credential ? '<label class="checkbox-row"><input type="checkbox" name="clearExpiry"> ' +
              label('advanced.clearExpiry') + '</label><label class="checkbox-row"><input type="checkbox" name="rotate"> ' +
              label('advanced.rotateSecret') + '</label>' : '') +
            '<div data-result role="status"></div></form>',
          footer: '<button class="btn" type="button" id="s3-cancel">' + label('common.cancel') +
            '</button><button class="btn btn-primary" type="submit" form="s3-credential-form">' + label('common.save') + '</button>',
          onMount: function () {
            ctx.$('s3-cancel').onclick = ctx.closeModal;
            bindForm(document, '#s3-credential-form', async function (fields, _, form) {
              var payload = { name: fields.credentialName.value.trim(), scope: fields.scope.value.trim(), enabled: fields.enabled.checked };
              var response;
              if (credential) {
                if (fields.expiry.value && fields.clearExpiry.checked) throw new Error(t('advanced.expiryConflict'));
                if (fields.expiry.value) payload.expires_at = Math.floor(Date.now() / 1000) + fields.expiry.valueAsNumber * 86400;
                if (fields.clearExpiry.checked) payload.clear_expires_at = true;
                if (fields.rotate.checked) payload.rotate_secret = true;
                response = await api(path + '/' + enc(credential.id), { method: 'PATCH', json: payload });
              } else {
                if (fields.expiry.value) payload.expires_in_days = fields.expiry.valueAsNumber;
                response = await post(path, payload);
              }
              if (form.isConnected) {
                if (response.secret_key) showSecret(response.credential.access_key, response.secret_key);
                else ctx.closeModal();
              }
              await load();
            });
          }
        });
      }
      function showSecret(accessKey, secretKey) {
        ctx.openModal({
          title: t('advanced.s3Credentials'),
          body: '<p>' + label('advanced.s3SecretNotice') + '</p><dl class="operations-metrics"><div><dt>' +
            label('advanced.accessKey') + '</dt><dd><code>' + esc(accessKey) + '</code></dd></div><div><dt>' +
            label('advanced.secretKey') + '</dt><dd><code class="break-all">' + esc(secretKey) + '</code></dd></div></dl>',
          footer: '<button class="btn" id="s3-copy" type="button">' + label('common.copy') +
            '</button><button class="btn btn-primary" id="s3-close" type="button">' + label('common.close') + '</button>',
          onMount: function () {
            ctx.$('s3-copy').onclick = function () { ctx.copyText(secretKey); };
            ctx.$('s3-close').onclick = ctx.closeModal;
          }
        });
      }
      root.querySelector('[data-create]').onclick = function () { edit(null); };
      refresh.onclick = load;
      load();
    }

    return { queueGroups: queueGroups, dbOutbox: dbOutbox, projectRealtime: projectRealtime, recovery: recovery, settings: settings };
  };
})();
