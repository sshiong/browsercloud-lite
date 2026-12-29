// Generated paths are validated again after lookup. CSS is only a shortcut
// for untruncated document paths without shadow or frame crossings.
function lookup(expected) {
  if (/^html:nth-of-type\(1\)(>[a-z][a-z0-9-]*:nth-of-type\([0-9]+\)){0,22}$/.test(expected)) {
    const hit = document.querySelector(expected);
    return hit && pathFor(hit) === expected ? hit : null;
  }
  let found = null;
  const walk = (root, prefix) => {
    const cursor = document.createTreeWalker(root, NodeFilter.SHOW_ELEMENT);
    for (let el = cursor.nextNode(); el; el = cursor.nextNode()) {
      const candidate = prefix + pathFor(el);
      if (candidate === expected) {
        if (found) throw Error('AMBIGUOUS_TARGET');
        found = el;
      }
      if (el.shadowRoot && expected.startsWith(candidate + '>>>')) {
        walk(el.shadowRoot, candidate + '>>>');
      }
      if (el.tagName === 'IFRAME' && expected.startsWith(candidate + '::frame::')) {
        const doc = el.contentDocument;
        if (doc?.documentElement) walk(doc, candidate + '::frame::');
      }
    }
  };
  walk(document, '');
  return found;
}
const found = lookup(expected);
