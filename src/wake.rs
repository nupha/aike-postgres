// Thin shim: framework provides wake-aware carriers; app owns job/drain strategy.
pub(crate) use zuqe_zapi::ZqWakeSender as WakeSender;

pub(crate) fn wake_channel<T: 'static>(
    cx: zuqe_zapi::ZqCtx<'_>,
) -> (WakeSender<T>, std::sync::mpsc::Receiver<T>) {
    cx.wake_channel()
}
