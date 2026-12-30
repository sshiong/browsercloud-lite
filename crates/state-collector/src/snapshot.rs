//! DOM snapshot evaluation, document fencing and per-session transport reuse.
use super::*;

impl CdpStateCollector {
    pub(super) async fn evaluate_page(
        &self,
        websocket_url: &str,
    ) -> anyhow::Result<EvaluatedPageState> {
        self.evaluate_state(websocket_url, None).await
    }

    pub(super) async fn evaluate_region(
        &self,
        websocket_url: &str,
        root_selector: &str,
    ) -> anyhow::Result<EvaluatedPageState> {
        self.evaluate_state(websocket_url, Some(root_selector))
            .await
    }

    pub(super) async fn evaluate_state(
        &self,
        websocket_url: &str,
        root_selector: Option<&str>,
    ) -> anyhow::Result<EvaluatedPageState> {
        let (mut socket, _) = timeout(Duration::from_secs(3), connect_ws(websocket_url))
            .await
            .map_err(|_| anyhow::anyhow!("CDP websocket connection timed out"))??;
        Self::read_snapshot(&mut socket, root_selector, None).await
    }

    // A checked-out socket is returned only after both document identity checks.
    // Cancellation, tab changes and CDP errors discard it with any pending replies.
    /// Cheap wake-up hint only. Never authorize an action or complete a wait
    /// from this sample. Cancellation drops the socket with any unread reply.
    pub async fn page_hint(&self, id: &str) -> Option<(String, String)> {
        let lock = self.collection_lock(id).await.ok()?;
        let _guard = lock.try_lock().ok()?;
        let (target, mut socket, probe) = self.snapshot_pool.lock().await.remove(id)?;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
        COUNT_CDP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tokio::time::timeout_at(
            deadline,
            socket.send(Message::Text(r#"{"id":8,"method":"Runtime.evaluate","params":{"expression":"[document.title.slice(0,1024),location.href]","returnByValue":true,"throwOnSideEffect":true}}"#.to_owned())),
        )
        .await
        .ok()?
        .ok()?;
        while let Ok(Some(Ok(message))) = tokio::time::timeout_at(deadline, socket.next()).await {
            let text = match message {
                Message::Text(text) => text,
                Message::Close(_) => break,
                _ => continue,
            };
            let mut v: serde_json::Value = serde_json::from_str(&text).ok()?;
            if v["id"] != 8 {
                continue;
            }
            let val = v
                .pointer_mut("/result/result/value")
                .map(serde_json::Value::take);
            self.snapshot_pool
                .lock()
                .await
                .insert(id.to_owned(), (target, socket, probe));
            return match val {
                Some(serde_json::Value::Array(mut items)) if items.len() == 2 => {
                    let url = match items.pop()? {
                        serde_json::Value::String(u) => u,
                        _ => return None,
                    };
                    let title = match items.pop()? {
                        serde_json::Value::String(t) => t,
                        _ => return None,
                    };
                    Some((title, url))
                }
                _ => None,
            };
        }
        None
    }

    /// One short renderer-side wakeup. No caller predicate or input goes to the page.
    /// Use a separate isolated world so page scripts cannot replace the observer.
    pub async fn title_changed(&self, id: &str, previous: &str) -> Option<bool> {
        let lock = self.collection_lock(id).await.ok()?;
        let _guard = lock.try_lock().ok()?;
        let (url, mut socket, probe) = self.snapshot_pool.lock().await.remove(id)?;
        let end = tokio::time::Instant::now() + Duration::from_millis(90);
        let (_, frame) = Self::query_document_frame(&mut socket, 9, end).await.ok()?;
        let mut world = None;
        for seq in [10, 11] {
            let msg = if seq == 10 {
                serde_json::json!({"id":seq,"method":"Page.createIsolatedWorld","params":{"frameId":frame,"worldName":"lite-wait"}})
            } else {
                let js=r#"new Promise(resolve=>{
                  const before=__PREVIOUS__;
                  const current=()=>document.title.slice(0,1024);
                  if(current()!==before || !document.head){resolve(true);return}
                  let timer;
                  const done=()=>{observer.disconnect();clearTimeout(timer);resolve(current()!==before)};
                  const observer=new MutationObserver(()=>{if(current()!==before)done()});
                  observer.observe(document.head,{childList:true,characterData:true,subtree:true});
                  timer=setTimeout(done,60)
                })"#.replace("__PREVIOUS__",&serde_json::to_string(previous).ok()?);
                serde_json::json!({"id":seq,"method":"Runtime.evaluate","params":{"contextId":world?,"expression":js,"returnByValue":true,"awaitPromise":true}})
            };
            COUNT_CDP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            socket.send(Message::Text(msg.to_string())).await.ok()?;
            loop {
                let message = socket.next().await?.ok()?;
                let Message::Text(text) = message else {
                    continue;
                };
                let v: serde_json::Value = serde_json::from_str(&text).ok()?;
                if v["id"] != seq {
                    continue;
                }
                if seq == 10 {
                    world = Some(v["result"]["executionContextId"].as_i64()?);
                    break;
                }
                let changed = v["result"]["result"]["value"].as_bool()?;
                self.snapshot_pool
                    .lock()
                    .await
                    .insert(id.to_owned(), (url, socket, probe));
                return Some(changed);
            }
        }
        None
    }

    pub async fn title_hint(&self, id: &str) -> Option<String> {
        self.page_hint(id).await.map(|(t, _)| t)
    }

    pub(super) async fn pooled_page(
        &self,
        id: &str,
        url: &str,
    ) -> anyhow::Result<EvaluatedPageState> {
        let cached = self.snapshot_pool.lock().await.remove(id);
        if let Some((target, mut socket, mut probe)) = cached.filter(|(target, ..)| target == url) {
            match Self::read_snapshot(&mut socket, None, Some(&mut probe)).await {
                Ok(page) => {
                    self.snapshot_pool
                        .lock()
                        .await
                        .insert(id.to_owned(), (target, socket, probe));
                    return Ok(page);
                }
                Err(e) if snapshot_failure_reason(&e) != "DOCUMENT_CHANGED" => {}
                Err(e) => return Err(e),
            }
        }
        let (mut socket, _) = timeout(Duration::from_secs(3), connect_ws(url)).await??;
        let mut probe = Probe::default();
        let page = Self::read_snapshot(&mut socket, None, Some(&mut probe)).await?;
        self.snapshot_pool
            .lock()
            .await
            .insert(id.to_owned(), (url.to_owned(), socket, probe));
        Ok(page)
    }

    fn probe_body() -> &'static str {
        concat!(
            r#"
            (() => {
              const requestedRoot = __REQUESTED_ROOT__;

              const selector = [
                'a[href]', 'button', 'input', 'select', 'textarea', 'summary', 'label[for]',
                '[contenteditable]:not([contenteditable="false"])',
                '[role="button"]', '[role="link"]', '[role="checkbox"]',
                '[role="radio"]', '[role="textbox"]', '[role="combobox"]',
                '[role="switch"]', '[role="slider"]', '[role="option"]',
                '[role="menuitem"]', '[role="menuitemradio"]', '[role="menuitemcheckbox"]',
                '[role="listbox"]', '[role="treeitem"]', '[role="tab"]',
                '[role="alert"]', '[role="status"]', '[role="dialog"]', '[role="alertdialog"]',
                '[aria-haspopup]', '[aria-expanded]', '[tabindex]'
              ].join(',');
              const accessibilityFor = (element) => {
                try {
                  const node = element.ownerDocument.defaultView
                    .getComputedAccessibleNode?.(element);
                  return node ? {role: node.role || null, name: node.name || null} : null;
                } catch (_) {
                  return null;
                }
              };
              const roleFor = (element) => {
                const accessibility = accessibilityFor(element);
                if (accessibility?.role) return String(accessibility.role).slice(0, 64);
                const explicit = element.getAttribute('role');
                if (explicit) return explicit.slice(0, 64);
                const tag = element.tagName.toLowerCase();
                if (tag === 'a') return 'link';
                if (tag === 'button') return 'button';
                if (tag === 'select') return 'combobox';
                if (tag === 'textarea') return 'textbox';
                if (tag === 'input') {
                  const type = (element.getAttribute('type') || 'text').toLowerCase();
                  if (type === 'checkbox') return 'checkbox';
                  if (type === 'radio') return 'radio';
                  if (type === 'submit' || type === 'button' || type === 'reset') return 'button';
                  return 'textbox';
                }
                return 'generic';
              };
              const nameFor = (element) => {
                const baseName = () => {
                  const accessibility = accessibilityFor(element);
                  if (accessibility?.name) return String(accessibility.name).slice(0, 256);
                  const aria = element.getAttribute('aria-label');
                  if (aria) return aria.slice(0, 256);
                  const labelledBy = element.getAttribute('aria-labelledby');
                  if (labelledBy) {
                    const labelled = labelledBy.split(/\s+/)
                      .map((id) => element.ownerDocument.getElementById(id)?.textContent || '')
                      .join(' ').trim();
                    if (labelled) return labelled.slice(0, 256);
                  }
                  if (element.labels?.length) {
                    const labelled = Array.from(element.labels)
                      .map((label) => label.textContent || '').join(' ').trim();
                    if (labelled) return labelled.slice(0, 256);
                  }
                  const type = (element.getAttribute('type') || '').toLowerCase();
                  if (type === 'password') return null;
                  if (['submit', 'button', 'reset'].includes(type)) {
                    const label = String(element.value || '').trim();
                    if (label) return label.slice(0, 256);
                  }
                  if (element.tagName === 'SELECT') {
                    const fallback = element.getAttribute('title')
                      || element.getAttribute('name')
                      || element.getAttribute('id') || '';
                    return fallback.trim().slice(0, 256) || null;
                  }
                  const text = element.innerText || element.getAttribute('alt')
                    || element.getAttribute('title') || element.getAttribute('placeholder') || '';
                  return text.trim().slice(0, 256) || null;
                };
                const base = baseName();
                if (element.tagName === 'SELECT' && element.options?.length) {
                  const labels = Array.from(element.options)
                    .filter((opt) => !opt.disabled)
                    .map((opt) => String(opt.textContent || opt.label || opt.value || '').trim())
                    .filter(Boolean)
                    .slice(0, 12);
                  if (labels.length) {
                    const summary = `[options: ${labels.join(' | ')}]`;
                    const combined = base ? `${base} ${summary}` : summary;
                    return combined.slice(0, 256);
                  }
                }
                return base;
              };
              const sensitiveFor = (element) => {
                const type = (element.getAttribute('type') || '').toLowerCase();
                const autocomplete = (element.getAttribute('autocomplete') || '').toLowerCase();
                const classification =
                  (element.getAttribute('data-classification') || '').toUpperCase();
                const identity = [
                  element.getAttribute('name'),
                  element.getAttribute('id'),
                  element.getAttribute('aria-label'),
                  element.getAttribute('placeholder')
                ].filter(Boolean).join(' ')
                  .replace(/([A-Z]+)([A-Z][a-z])/g, '$1 $2')
                  .replace(/([a-z0-9])([A-Z])/g, '$1 $2');
                const sensitiveIdentity =
                  /(^|[^a-z])(password|passwd|pwd|passcode|otp|one.?time.?code|pin|cvv|cvc|card.?number|account.?number|routing.?number|secret|token|api.?key|private.?key|ssn|social.?security)([^a-z]|$)/i;
                const sensitiveAutocomplete = new Set([
                  'current-password', 'new-password', 'one-time-code', 'cc-number', 'cc-csc',
                  'cc-exp', 'cc-exp-month', 'cc-exp-year', 'transaction-amount',
                  'transaction-currency'
                ]);
                return type === 'password' || type === 'hidden'
                  || element.hasAttribute('data-sensitive')
                  || element.hasAttribute('data-private')
                  || element.hasAttribute('data-redact')
                  || classification === 'SENSITIVE'
                  || classification === 'HIGHLY_SENSITIVE'
                  || autocomplete.split(/\s+/).some((token) => sensitiveAutocomplete.has(token))
                  || sensitiveIdentity.test(identity);
              };
              const normalizeContext = (value) => String(value || '')
                .replace(/\s+/g, ' ').trim().slice(0, 512);
              const semanticContextFor = (element) => {
                const entityRoles = new Set(['row', 'listitem', 'treeitem']);
                const explicitKeys = [
                  'data-agent-entity-id', 'data-entity-id', 'data-row-key',
                  'data-item-key', 'data-key'
                ];
                const composedParent = (node) => {
                  if (node.parentElement) return node.parentElement;
                  const root = node.getRootNode?.();
                  return root && root.host instanceof Element ? root.host : null;
                };
                let current = element;
                for (let depth = 0; current && depth < 12; depth += 1) {
                  const adapterHash = normalizeContext(
                    current.getAttribute('data-agent-entity-hash')
                  ).toLowerCase();
                  const adapterScope = normalizeContext(
                    current.getAttribute('data-agent-entity-scope')
                  );
                  const adapterType = normalizeContext(
                    current.getAttribute('data-agent-entity-type')
                  );
                  if (
                    /^[a-f0-9]{64}$/.test(adapterHash)
                    && /^[A-Za-z][A-Za-z0-9_.:-]{0,127}$/.test(adapterScope)
                    && /^[A-Za-z][A-Za-z0-9_.:-]{0,127}$/.test(adapterType)
                  ) {
                    return `adapter:${adapterScope}:${adapterType}:${adapterHash}`;
                  }
                  for (const attribute of explicitKeys) {
                    const key = normalizeContext(current.getAttribute(attribute));
                    if (key) return `key:${attribute}:${key}`;
                  }
                  const role = normalizeContext(current.getAttribute('role')).toLowerCase();
                  const tag = current.tagName.toLowerCase();
                  if (entityRoles.has(role) || tag === 'tr' || tag === 'li') {
                    const label = normalizeContext(
                      current.getAttribute('aria-label') || current.innerText || current.textContent
                    );
                    if (label) return `container:${role || tag}:${label}`;
                  }
                  current = composedParent(current);
                }
                return null;
              };
              "#,
            include_str!("dom_path.js"),
            r#"
              const visibilityFor = (element, rect, frameOffsetX, frameOffsetY) => {
                let current = element;
                let reason = null;
                while (current && current.nodeType === Node.ELEMENT_NODE) {
                  const style = current.ownerDocument.defaultView.getComputedStyle(current);
                  if (current.hidden) { reason = 'HIDDEN_ATTRIBUTE'; break; }
                  if (current.getAttribute('aria-hidden') === 'true') { reason = 'ARIA_HIDDEN'; break; }
                  if (style.display === 'none') { reason = 'DISPLAY_NONE'; break; }
                  if (style.visibility === 'hidden' || style.visibility === 'collapse') {
                    reason = 'VISIBILITY_HIDDEN'; break;
                  }
                  if (Number.parseFloat(style.opacity || '1') <= 0.01) {
                    reason = 'OPACITY_ZERO'; break;
                  }
                  if (style.pointerEvents === 'none') { reason = 'POINTER_EVENTS_NONE'; break; }
                  if (current.tagName === 'DETAILS' && !current.open
                      && element !== current.querySelector(':scope > summary')) {
                    reason = 'COLLAPSED'; break;
                  }
                  current = current.parentElement || current.getRootNode?.()?.host || null;
                }
                if (!reason && (rect.width <= 0 || rect.height <= 0)) reason = 'ZERO_SIZE';
                const round1 = (v) => Math.round(v * 10) / 10;
                const global = {
                  x: round1(rect.x + frameOffsetX), y: round1(rect.y + frameOffsetY),
                  width: round1(rect.width), height: round1(rect.height)
                };
                const cx = global.x + global.width / 2;
                const cy = global.y + global.height / 2;
                const inViewport = (global.width < window.innerWidth && global.height < window.innerHeight)
                  ? (cx >= 1 && cx < window.innerWidth - 1 && cy >= 1 && cy < window.innerHeight - 1)
                  : (global.x + global.width > 0 && global.y + global.height > 0
                    && global.x < window.innerWidth && global.y < window.innerHeight);
                if (!reason && !inViewport) reason = 'OUTSIDE_VIEWPORT';
                let occluded = false;
                if (!reason) {
                  const x = Math.max(0, Math.min(rect.x + rect.width / 2,
                    element.ownerDocument.defaultView.innerWidth - 1));
                  const y = Math.max(0, Math.min(rect.y + rect.height / 2,
                    element.ownerDocument.defaultView.innerHeight - 1));
                  const hit = element.ownerDocument.elementFromPoint(x, y);
                  occluded = !!hit && hit !== element && !element.contains(hit) && !hit.contains(element);
                  if (occluded) reason = 'OCCLUDED';
                }
                return { visible: reason === null, reason, inViewport, occluded, global };
              };
              let root = document;
              if (requestedRoot !== null) {
                if (requestedRoot === 'document') {
                  root = document.documentElement;
                } else {
                  try {
                    root = document.querySelector(requestedRoot);
                  } catch (_) {
                    return {
                      url: location.href,
                      title: document.title.slice(0, 1024),
                      documentReadyState: document.readyState,
                      error: 'REGION_SELECTOR_INVALID'
                    };
                  }
                }
                if (!root) {
                  return {
                    url: location.href,
                    title: document.title.slice(0, 1024),
                    documentReadyState: document.readyState,
                    error: 'REGION_ROOT_NOT_FOUND'
                  };
                }
              }
              const candidates = [];
              const opaqueFrames = [];
              const visited = new Set();
              const interactiveCandidate = (element) => {
                if (!element.matches?.(selector)) return false;
                if (!element.matches('label[for]')) return true;
                const control = element.control;
                return !!control && ['checkbox', 'radio'].includes(
                  (control.getAttribute('type') || '').toLowerCase())
                  && !control.disabled && !sensitiveFor(control);
              };
              const walk = (walkRoot, frameId = 'main', offsetX = 0, offsetY = 0, prefix = '') => {
                const walker = document.createTreeWalker(walkRoot, NodeFilter.SHOW_ELEMENT);
                for (let element = walkRoot.nodeType === 1 ? walkRoot : walker.nextNode();
                     element; element = walker.nextNode()) {
                  const isCandidate = candidates.length <= budget && interactiveCandidate(element);
                  const isContainer = !!element.shadowRoot || element.tagName === 'IFRAME';
                  if (!isCandidate && !isContainer) continue;
                  const path = `${prefix}${pathFor(element)}`;
                  if (isCandidate && !visited.has(`${frameId}:${path}`)) {
                    visited.add(`${frameId}:${path}`);
                    candidates.push({ element, path, frameId, offsetX, offsetY });
                  }
                  if (element.shadowRoot) {
                    walk(element.shadowRoot, frameId, offsetX, offsetY, `${path}>>>`);
                  }
                  if (element.tagName === 'IFRAME') {
                    let frameDocument = null;
                    try {
                      frameDocument = element.contentDocument;
                      if (frameDocument?.documentElement) {
                        const frameRect = element.getBoundingClientRect();
                        walk(frameDocument, `frame:${path}`, offsetX + frameRect.x,
                          offsetY + frameRect.y, `${path}::frame::`);
                      }
                    } catch (_) { /* projected below as an opaque boundary */ }
                    if (!frameDocument?.documentElement) {
                      const frameRect = element.getBoundingClientRect();
                      const visibility = visibilityFor(element, frameRect, offsetX, offsetY);
                      let origin = null;
                      try {
                        const candidateUrl = new URL(element.getAttribute('src') || '',
                          element.ownerDocument.location.href);
                        if ((candidateUrl.protocol === 'http:' || candidateUrl.protocol === 'https:')
                            && candidateUrl.origin !== 'null') {
                          origin = candidateUrl.origin;
                        }
                      } catch (_) { /* malformed/data/blob URL remains originless */ }
                      const sandboxed = element.hasAttribute('sandbox')
                        && !element.sandbox.contains('allow-same-origin');
                      let boundaryReason = sandboxed ? 'SANDBOXED' : 'INACCESSIBLE';
                      try {
                        if (!sandboxed && origin && origin !== element.ownerDocument.location.origin) {
                          boundaryReason = 'CROSS_ORIGIN';
                        }
                      } catch (_) { boundaryReason = 'CROSS_ORIGIN'; }
                      opaqueFrames.push({
                        path,
                        frameRef: '',
                        parentFrameId: frameId,
                        origin,
                        bounds: frameRect.width > 0 && frameRect.height > 0
                          ? visibility.global : null,
                        boundaryReason,
                        visible: visibility.visible,
                        inViewport: visibility.inViewport,
                        occluded: visibility.occluded,
                        visibilityReason: visibility.reason,
                        interactionStrategy: 'BOUNDED_VISION_THEN_HUMAN_HANDOFF'
                      });
                    }
                  }
                }
              };
              walk(root);
              // A receiver check needs geometry only for the target and
              // possible ambiguity witnesses. Keep all matches for Rust to
              // apply the same semantic, visibility and actionability fences.

              let subset = candidates.slice(0, budget);
              if (receiverPath !== null) {
                const hit = subset.find(c => c.path === receiverPath);
                if (!hit) subset = [];
                else {
                  const role = roleFor(hit.element);
                  const sensitive = sensitiveFor(hit.element);
                  const name = sensitive ? null : nameFor(hit.element);
                  subset = subset.filter(c => c.path === receiverPath ||
                    (c.frameId === hit.frameId && roleFor(c.element) === role &&
                      sensitiveFor(c.element) === sensitive &&
                      (sensitive || nameFor(c.element) === name)));
                }
              }
              const targets = subset
                .map(({ element, path, frameId, offsetX, offsetY }) => {
                  const rect = element.getBoundingClientRect();
                  const visibility = visibilityFor(element, rect, offsetX, offsetY);
                  const sensitive = sensitiveFor(element);
                  const rawControlType =
                    (element.getAttribute('type') || element.type || '').slice(0, 64) || null;
                  const autocompleteTokens =
                    (element.getAttribute('autocomplete') || '').toLowerCase().split(/\s+/);
                  const otpIdentity = [
                    element.getAttribute('name'), element.getAttribute('id'),
                    element.getAttribute('aria-label'), element.getAttribute('placeholder')
                  ].filter(Boolean).join(' ')
                    .replace(/([A-Z]+)([A-Z][a-z])/g, '$1 $2')
                    .replace(/([a-z0-9])([A-Z])/g, '$1 $2');
                  const explicitOtpIdentity = /(^|[^a-z])(otp|one.?time.?code)([^a-z]|$)/i.test(otpIdentity);
                  const controlType = sensitive && (autocompleteTokens.includes('one-time-code') || explicitOtpIdentity)
                    ? 'one-time-code' : rawControlType;
                  const rawValue = !sensitive && 'value' in element
                    ? String(element.value ?? '').slice(0, 512) : null;
                  return {
                    path,
                    role: roleFor(element),
                    name: sensitive ? null : nameFor(element),
                    semanticContext: semanticContextFor(element),
                    value: rawValue || null,
                    controlType,
                    bounds: rect.width > 0 && rect.height > 0 ? visibility.global : null,
                    enabled: !element.disabled && element.getAttribute('aria-disabled') !== 'true',
                    visible: visibility.visible,
                    sensitive,
                    focused: element.getRootNode().activeElement === element,
                    checked: 'checked' in element ? !!element.checked : null,
                    selected: 'selected' in element ? !!element.selected : null,
                    interactive: interactiveCandidate(element),
                    frameId,
                    inViewport: visibility.inViewport,
                    occluded: visibility.occluded,
                    visibilityReason: visibility.reason
                  };
                });
              const documentElement = document.documentElement;
              const body = document.body;
              const layoutSignature = JSON.stringify({
                viewport: [window.innerWidth, window.innerHeight, window.scrollX, window.scrollY],
                document: [
                  documentElement?.scrollWidth || 0,
                  documentElement?.scrollHeight || 0,
                  documentElement?.clientWidth || 0,
                  documentElement?.clientHeight || 0,
                  body?.scrollWidth || 0,
                  body?.scrollHeight || 0
                ],
                targets: targets.map((target) => [
                  target.path, target.bounds, target.visible, target.inViewport, target.occluded
                ]),
                opaqueFrames: opaqueFrames.slice(0, 32).map((frame) => [
                  frame.path, frame.bounds, frame.visible, frame.inViewport, frame.occluded
                ])
              });
              const activeElement = document.activeElement;
              return {
                url: location.href,
                title: document.title.slice(0, 1024),
                documentReadyState: document.readyState,
                targets,
                opaqueFrames: opaqueFrames.slice(0, 32),
                truncated: candidates.length > budget,
                rootPath: requestedRoot === null ? null : pathFor(root),
                layoutSignature,
                focusPath: activeElement && activeElement !== document.body
                  ? pathFor(activeElement) : '',
                documentFocused: document.hasFocus()
              };
            })()
        "#
        )
    }

    fn direct_probe(root_selector: Option<&str>) -> String {
        let root = serde_json::to_string(&root_selector).expect("selector");
        let path = RECEIVER_PATH.try_with(Clone::clone).ok();
        let path = serde_json::to_string(&path).expect("path");
        let budget = if EXTENDED_SCAN.try_with(|_| ()).is_ok() {
            4096
        } else {
            200
        };
        let body = Self::probe_body().replace("__REQUESTED_ROOT__", &root);
        let expression = format!("((receiverPath,budget)=>{body})({path},{budget})");
        let request = serde_json::json!({
            "id": 1,
            "method": "Runtime.evaluate",
            "params": {
                "expression": expression,
                "returnByValue": true,
                "awaitPromise": true
            }
        });
        request.to_string()
    }

    // Only the function is retained. Every invocation walks the live DOM
    // between two loader checks. No DOM objects or results are cached.
    async fn probe_call(
        socket: &mut SnapshotSocket,
        probe: &mut Probe,
        document: &str,
        end: tokio::time::Instant,
    ) -> anyhow::Result<Option<String>> {
        if probe.document.is_empty() {
            probe.document = document.to_owned();
            return Ok(None);
        }
        // Reopen on document rotation, dropping all remote handles with the socket.
        anyhow::ensure!(probe.document == document, "SNAPSHOT_SOCKET_ROTATED");
        if probe.object.is_none() {
            static INSTALL: std::sync::OnceLock<String> = std::sync::OnceLock::new();
            let install = INSTALL.get_or_init(|| {
                let body = Self::probe_body().replace("__REQUESTED_ROOT__", "null");
                serde_json::json!({"id":5,"method":"Runtime.evaluate","params":{
                    "expression":format!("((receiverPath,budget)=>{body})")
                }})
                .to_string()
            });
            COUNT_CDP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            PROBE_BYTES.fetch_add(install.len() as u64, std::sync::atomic::Ordering::Relaxed);
            tokio::time::timeout_at(end, socket.send(Message::Text(install.clone()))).await??;
            let result = Self::wait_cdp_reply(socket, 5, "Runtime.evaluate", end).await?;
            anyhow::ensure!(
                result["result"]["type"] == "function",
                "PROBE_INSTALL_FAILED"
            );
            probe.object = Some(
                result["result"]["objectId"]
                    .as_str()
                    .context("PROBE_UNAVAILABLE")?
                    .to_owned(),
            );
        }
        let path = RECEIVER_PATH.try_with(Clone::clone).ok();
        let mut params = serde_json::json!({
            "objectId":probe.object,"functionDeclaration":"function(){return this(null,200)}",
            "returnByValue":true
        });
        if path.is_some() || EXTENDED_SCAN.try_with(|_| ()).is_ok() {
            let budget = if EXTENDED_SCAN.try_with(|_| ()).is_ok() {
                4096
            } else {
                200
            };
            params["functionDeclaration"] = "function(p,n){return this(p,n)}".into();
            params["arguments"] = serde_json::json!([{"value":path},{"value":budget}]);
        }
        Ok(Some(
            serde_json::json!({"id":1,"method":"Runtime.callFunctionOn","params":params})
                .to_string(),
        ))
    }

    pub(super) async fn read_snapshot(
        socket: &mut SnapshotSocket,
        root_selector: Option<&str>,
        probe: Option<&mut Probe>,
    ) -> anyhow::Result<EvaluatedPageState> {
        let response_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let document_identity = Self::query_document_identity(socket, 3, response_deadline).await?;
        let payload = match probe {
            Some(p) => Self::probe_call(socket, p, &document_identity, response_deadline).await?,
            None => None,
        }
        .unwrap_or_else(|| Self::direct_probe(root_selector));
        PROBE_BYTES.fetch_add(payload.len() as u64, std::sync::atomic::Ordering::Relaxed);
        COUNT_CDP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tokio::time::timeout_at(response_deadline, socket.send(Message::Text(payload)))
            .await
            .map_err(|_| anyhow::anyhow!("CDP Runtime.evaluate timed out"))??;
        while let Some(message) = tokio::time::timeout_at(response_deadline, socket.next())
            .await
            .map_err(|_| anyhow::anyhow!("CDP Runtime.evaluate timed out"))?
        {
            anyhow::ensure!(
                tokio::time::Instant::now() < response_deadline,
                "CDP Runtime.evaluate timed out"
            );
            let text = match message? {
                Message::Text(text) => text,
                Message::Close(_) => break,
                _ => continue,
            };
            // Decode the large target list directly into its final types instead
            // of allocating and tearing down an intermediate JSON tree.
            #[derive(Deserialize)]
            struct Envelope {
                id: Option<u64>,
                error: Option<serde_json::Value>,
                result: Option<Evaluation>,
            }
            #[derive(Deserialize)]
            struct Evaluation {
                result: Option<RemoteObject>,
            }
            #[derive(Deserialize)]
            struct RemoteObject {
                value: Option<EvaluatedPageState>,
            }
            let response: Envelope = serde_json::from_str(&text)?;
            if response.id != Some(1) {
                continue;
            }
            if let Some(error) = response.error {
                anyhow::bail!("CDP Runtime.evaluate failed: {error}");
            }
            let mut evaluated = response
                .result
                .and_then(|r| r.result)
                .and_then(|r| r.value)
                .ok_or_else(|| anyhow::anyhow!("CDP response has no by-value result"))?;
            if let Some(error) = evaluated.error.as_deref() {
                anyhow::bail!(error.to_owned());
            }
            anyhow::ensure!(
                tokio::time::Instant::now() < response_deadline,
                "CDP Runtime.evaluate timed out"
            );
            let current_identity =
                Self::query_document_identity(socket, 4, response_deadline).await?;
            anyhow::ensure!(
                current_identity == document_identity,
                SnapshotFailure("DOCUMENT_CHANGED", "CDP document changed during snapshot")
            );
            evaluated.document_identity = document_identity;
            for target in &mut evaluated.targets {
                target
                    .document_identity
                    .clone_from(&evaluated.document_identity);
            }
            return Ok(evaluated);
        }
        anyhow::bail!("CDP websocket closed before Runtime.evaluate completed")
    }

    pub(super) async fn query_document_identity<S>(
        socket: &mut tokio_tungstenite::WebSocketStream<S>,
        command_id: i64,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<String>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        Ok(Self::query_document_frame(socket, command_id, deadline)
            .await?
            .0)
    }

    pub(super) async fn query_document_frame<S>(
        socket: &mut tokio_tungstenite::WebSocketStream<S>,
        command_id: i64,
        deadline: tokio::time::Instant,
    ) -> anyhow::Result<(String, String)>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        COUNT_CDP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tokio::time::timeout_at(
            deadline,
            socket.send(Message::Text(
                serde_json::json!({"id":command_id,"method":"Page.getFrameTree"}).to_string(),
            )),
        )
        .await
        .map_err(|_| anyhow::anyhow!("CDP Page.getFrameTree timed out"))??;
        while let Some(message) = tokio::time::timeout_at(deadline, socket.next())
            .await
            .map_err(|_| anyhow::anyhow!("CDP Page.getFrameTree timed out"))?
        {
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "CDP Page.getFrameTree timed out"
            );
            let Message::Text(text) = message? else {
                continue;
            };
            let response: serde_json::Value = serde_json::from_str(&text)?;
            if response["id"].as_i64() != Some(command_id) {
                continue;
            }
            anyhow::ensure!(
                response.get("error").is_none(),
                "CDP Page.getFrameTree was rejected"
            );
            let frame = &response["result"]["frameTree"]["frame"];
            let identifier = |name: &str| {
                frame[name].as_str().filter(|value| {
                    !value.is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
                })
            };
            let (Some(frame_id), Some(loader_id)) = (identifier("id"), identifier("loaderId"))
            else {
                anyhow::bail!(SnapshotFailure(
                    "DOCUMENT_IDENTITY_UNAVAILABLE",
                    "CDP main document identity is unavailable"
                ));
            };
            anyhow::ensure!(
                frame.get("parentId").is_none(),
                SnapshotFailure(
                    "DOCUMENT_IDENTITY_UNAVAILABLE",
                    "CDP main document identity is unavailable"
                )
            );
            return Ok((
                hex_sha256(serde_json::to_string(&(frame_id, loader_id))?.as_bytes()),
                frame_id.to_owned(),
            ));
        }
        anyhow::bail!("CDP websocket closed before Page.getFrameTree completed")
    }
}
