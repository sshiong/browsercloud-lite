//! Per-session diff history. Count owned capacity once, outside the live map lock.
//! The collector's current state remains usable even if it exceeds this history budget.
use super::*;
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
pub(super) struct History(Vec<(Arc<CurrentState>, usize)>);
impl History {
    pub(super) fn iter(&self) -> impl Iterator<Item = &Arc<CurrentState>> {
        self.0.iter().map(|(s, _)| s)
    }
    pub(super) fn last(&self) -> Option<&Arc<CurrentState>> {
        self.0.last().map(|(s, _)| s)
    }
    pub(super) fn push(&mut self, state: Arc<CurrentState>, bytes: usize) {
        self.0
            .retain(|(s, _)| s.state_version != state.state_version);
        if bytes > MAX_BYTES {
            self.0.clear();
            return;
        }
        self.0.push((state, bytes));
        let mut total = self.0.iter().map(|(_, b)| b).sum::<usize>();
        while self.0.len() > 8 || total > MAX_BYTES {
            total -= self.0.remove(0).1;
        }
    }
}

pub(super) fn owned_bytes(s: &CurrentState) -> usize {
    fn opt(v: &Option<String>) -> usize {
        v.as_ref().map_or(0, String::capacity)
    }
    fn vec_bytes<T>(v: &Vec<T>, nested: impl Fn(&T) -> usize) -> usize {
        v.capacity() * std::mem::size_of::<T>() + v.iter().map(nested).sum::<usize>()
    }
    let r = &s.regional_stability;
    std::mem::size_of::<CurrentState>()
        + s.session_id.capacity()
        + s.title.capacity()
        + s.url.capacity()
        + s.content_hash.capacity()
        + s.document_ready_state.capacity()
        + s.active_tab_id.capacity()
        + vec_bytes(&s.targets, |t| {
            t.target_ref.capacity()
                + t.element_id.capacity()
                + t.role.capacity()
                + t.frame_id.capacity()
                + opt(&t.control_type)
                + opt(&t.name)
                + opt(&t.value)
                + opt(&t.visibility_reason)
        })
        + vec_bytes(&s.tabs, |t| {
            t.tab_id.capacity() + t.title.capacity() + t.url.capacity()
        })
        + vec_bytes(&s.native_dialogs, |d| {
            d.dialog_id.capacity()
                + d.tab_id.capacity()
                + d.dialog_type.capacity()
                + d.message.capacity()
                + d.default_prompt.capacity()
        })
        + vec_bytes(&s.downloads, |d| {
            d.download_id.capacity()
                + d.filename.capacity()
                + d.mime_type.capacity()
                + d.status.capacity()
        })
        + vec_bytes(&s.opaque_frames, |f| {
            f.frame_ref.capacity()
                + f.parent_frame_id.capacity()
                + f.boundary_reason.capacity()
                + f.interaction_strategy.capacity()
                + opt(&f.origin)
                + opt(&f.visibility_reason)
        })
        + vec_bytes(&r.stable_regions, |r| r.element_id.capacity())
        + vec_bytes(&r.unstable_regions, |r| {
            r.element_id.capacity() + r.reason.capacity()
        })
}
