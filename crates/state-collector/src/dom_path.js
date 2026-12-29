// Local to one synchronous CDP evaluation. Only scan as far as the
// requested sibling, even for a list with thousands of unobserved rows.
const ordinal = new WeakMap(), scans = new WeakMap(), paths = new WeakMap();
function nth(el) {
  if (ordinal.has(el)) return ordinal.get(el);
  const parent = el.parentNode;
  if (!parent) return 1;
  let scan = scans.get(parent);
  if (!scan) {
    scan = {next:parent.firstElementChild, counts:new Map()};
    scans.set(parent, scan);
  }
  while (scan.next) {
    const child = scan.next, key = child.tagName;
    const index = (scan.counts.get(key) || 0) + 1;
    scan.counts.set(key,index);
    ordinal.set(child,index);
    scan.next = child.nextElementSibling;
    if (child === el) return index;
  }
  throw Error('DOM_CHANGED');
}
function pathFor(element) {
  const known = paths.get(element);
  if (known) return known;
  const parts = [];
  let current = element;
  while (current && current.nodeType === Node.ELEMENT_NODE && parts.length < 24) {
    parts.push(current.tagName.toLowerCase()+':nth-of-type('+nth(current)+')');
    if (current.parentElement) current = current.parentElement;
    else {
      const root = current.getRootNode?.();
      if (!(root instanceof ShadowRoot)) break;
      parts.push('>>shadow>>');
      current = root.host;
    }
  }
  const path = parts.reverse().join('>');
  paths.set(element,path);
  return path;
}
