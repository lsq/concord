//! A profile script: `main(config)` over a whole profile as JSON, with `console`, `fetch` and
//! `jsyaml`.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::task::{Context as TaskContext, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use concord_common::console::console_line;
use concord_common::sync::lock;
use concord_config::ConfigError;
use rquickjs::function::Opt;
use rquickjs::{
    CatchResultExt, CaughtError, Context, Ctx, Function, Object, Promise, Runtime, Value,
};

use crate::{Console, Level};

const ENTRY: &str = "main";

const MEMORY_PER_INPUT_BYTE: usize = 16;
const MEMORY_FLOOR: usize = 256 << 20;
const OUTPUT_PER_INPUT_BYTE: usize = 2;
const OUTPUT_FLOOR: usize = 64 << 20;
const INPUT_BYTES_PER_SECOND: usize = 2 << 20;
const TIME_FLOOR: Duration = Duration::from_secs(10);
const MAX_CONSOLE_LINES: usize = 256;
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);
const JS_YAML: &str = include_str!("js-yaml.min.js");

const CONSOLE: &str = r#"(() => {
  const log = globalThis.__log;
  delete globalThis.__log;
  const text = (values) => values.map((value) => {
    if (typeof value === "string") return value;
    try { return JSON.stringify(value) ?? String(value); } catch { return String(value); }
  }).join(" ");
  globalThis.console = Object.fromEntries(
    ["log", "info", "warn", "error", "debug", "trace"].map((level) => [level, (...values) => log(level, text(values))]),
  );
})();"#;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptFetchError(String);

impl ScriptFetchError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for ScriptFetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ScriptFetchError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptFetchRequest {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScriptFetchResponse {
    pub status: u16,
    pub text: String,
}

pub type ScriptFetchFuture =
    Pin<Box<dyn Future<Output = Result<ScriptFetchResponse, ScriptFetchError>> + Send>>;

/// Sends a profile script's `fetch` request.
pub type ScriptFetch = Arc<dyn Fn(ScriptFetchRequest) -> ScriptFetchFuture + Send + Sync>;

struct FetchState<'js> {
    pending: HashMap<u64, (Function<'js>, Function<'js>)>,
    receiver: Receiver<(u64, Result<ScriptFetchResponse, ScriptFetchError>)>,
    next_id: u64,
}

struct Signal(std::sync::Mutex<bool>, std::sync::Condvar);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *lock(&self.0) = true;
        self.1.notify_one();
    }
}

fn block_on_until<F: Future>(future: F, deadline: Instant) -> Result<F::Output, ()> {
    let signal = Arc::new(Signal(
        std::sync::Mutex::new(false),
        std::sync::Condvar::new(),
    ));
    let waker = Waker::from(signal.clone());
    let mut context = TaskContext::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => return Ok(value),
            Poll::Pending => {
                let now = Instant::now();
                if now >= deadline {
                    return Err(());
                }
                let ready = lock(&signal.0);
                if !*ready {
                    let (mut ready, _) = signal
                        .1
                        .wait_timeout(ready, deadline.saturating_duration_since(now))
                        .unwrap_or_else(|err| err.into_inner());
                    *ready = false;
                } else {
                    drop(ready);
                }
            }
        }
    }
}

/// What one run may take: the script blocks the config it makes, so a run that never ends
/// would leave the host without one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Budget {
    memory: usize,
    output: usize,
    time: Duration,
}

impl Budget {
    fn for_input(bytes: usize) -> Budget {
        let seconds = u64::try_from(bytes / INPUT_BYTES_PER_SECOND).unwrap_or(u64::MAX);
        Budget {
            memory: bytes
                .saturating_mul(MEMORY_PER_INPUT_BYTE)
                .max(MEMORY_FLOOR),
            output: bytes
                .saturating_mul(OUTPUT_PER_INPUT_BYTE)
                .max(OUTPUT_FLOOR),
            time: Duration::from_secs(seconds).max(TIME_FLOOR),
        }
    }
}

/// Runs `main(config)` of `script` over `config`, a JSON object. `None`: `main` returned
/// `undefined` or `null`, which keeps the config as given, whatever it did to its argument.
pub fn run_profile_script(
    script: &[u8],
    config: &str,
    console: Console,
) -> Result<Option<String>, ConfigError> {
    run(
        script,
        config,
        Budget::for_input(config.len()),
        console,
        None,
    )
}

/// As [`run_profile_script`], with a host-supplied `fetch` available to the script.
pub fn run_profile_script_with_fetch(
    script: &[u8],
    config: &str,
    console: Console,
    fetch: Option<ScriptFetch>,
) -> Result<Option<String>, ConfigError> {
    run(
        script,
        config,
        Budget::for_input(config.len()),
        console,
        fetch,
    )
}

fn run(
    script: &[u8],
    config: &str,
    budget: Budget,
    console: Console,
    fetch: Option<ScriptFetch>,
) -> Result<Option<String>, ConfigError> {
    let fail = |err: rquickjs::Error| match err {
        // A heap too small for the engine's own objects.
        rquickjs::Error::Allocation => ConfigError::new(over_memory(budget.memory)),
        err => ConfigError::new(err.to_string()),
    };
    let runtime = Runtime::new().map_err(fail)?;
    runtime.set_memory_limit(budget.memory);
    let deadline = Instant::now() + budget.time;
    runtime.set_interrupt_handler(Some(Box::new(move || Instant::now() >= deadline)));
    let context = Context::full(&runtime).map_err(fail)?;
    let (sender, receiver) = mpsc::channel();
    context.with(|ctx| {
        let explain = |error: CaughtError<'_>| ConfigError::new(describe(error, budget.memory));
        install_console(&ctx, console)
            .catch(&ctx)
            .map_err(explain)?;
        let state = std::rc::Rc::new(RefCell::new(FetchState {
            pending: HashMap::new(),
            receiver,
            next_id: 0,
        }));
        if let Some(fetch) = fetch {
            install_fetch(&ctx, fetch, sender, state.clone())
                .catch(&ctx)
                .map_err(explain)?;
        }
        ctx.eval::<Value<'_>, _>(JS_YAML.as_bytes())
            .catch(&ctx)
            .map_err(explain)?;
        ctx.eval::<Value<'_>, _>(script)
            .catch(&ctx)
            .map_err(explain)?;
        // A top-level `const main` is a lexical binding, not a property of the global object.
        let entry: Function<'_> = ctx
            .eval(ENTRY.as_bytes())
            .map_err(|_| ConfigError::new(format!("script does not define {ENTRY}()")))?;
        let parsed: Value<'_> = ctx.json_parse(config).catch(&ctx).map_err(|error| {
            let full = out_of_memory(&error, budget.memory);
            ConfigError::new(full.unwrap_or_else(|| "profile is not valid JSON".to_string()))
        })?;
        let result: Value<'_> = entry.call((parsed,)).catch(&ctx).map_err(explain)?;
        let result = match result.as_promise() {
            Some(promise) => settle_with_fetch(&ctx, promise, deadline, &state)
                .catch(&ctx)
                .map_err(|error| match error {
                    CaughtError::Error(rquickjs::Error::WouldBlock) => ConfigError::new(format!(
                        "{ENTRY}() returned a Promise that did not settle"
                    )),
                    other => explain(other),
                })?,
            None => result,
        };
        if result.is_undefined() || result.is_null() {
            return Ok(None);
        }
        let json = ctx
            .json_stringify(result)
            .catch(&ctx)
            .map_err(explain)?
            .ok_or_else(|| {
                ConfigError::new(format!("{ENTRY}() returned a value that is not JSON"))
            })?;
        let text = json
            .to_string()
            .map_err(|error| match error {
                rquickjs::Error::Unknown => rquickjs::Error::Exception,
                other => other,
            })
            .catch(&ctx)
            .map_err(explain)?;
        if text.len() > budget.output {
            let most = budget.output >> 20;
            return Err(ConfigError::new(format!(
                "{ENTRY}() output exceeds {most} MiB"
            )));
        }
        Ok(Some(text))
    })
}

fn settle_with_fetch<'js>(
    ctx: &Ctx<'js>,
    promise: &Promise<'js>,
    deadline: Instant,
    state: &std::rc::Rc<RefCell<FetchState<'js>>>,
) -> rquickjs::Result<Value<'js>> {
    let mut failed: Option<Value<'js>> = None;
    loop {
        if let Some(settled) = promise.result::<Value<'js>>() {
            return settled;
        }
        while let Ok((id, result)) = {
            let state = state.borrow();
            state.receiver.try_recv()
        } {
            deliver_fetch(ctx, state, id, result)?;
        }
        match promise.finish::<Value<'js>>() {
            Ok(value) => return Ok(value),
            Err(rquickjs::Error::Exception) => {
                let thrown = ctx.catch();
                if let Some(settled) = promise.result::<Value<'js>>() {
                    return settled;
                }
                if Instant::now() >= deadline {
                    return Err(ctx.throw(thrown));
                }
                failed = Some(thrown);
            }
            Err(rquickjs::Error::WouldBlock) => {
                let now = Instant::now();
                if now >= deadline {
                    return match failed {
                        Some(thrown) => Err(ctx.throw(thrown)),
                        None => Err(rquickjs::Error::WouldBlock),
                    };
                }
                let pending = state.borrow().pending.len();
                if pending == 0 {
                    return match failed {
                        Some(thrown) => Err(ctx.throw(thrown)),
                        None => Err(rquickjs::Error::WouldBlock),
                    };
                }
                let received = {
                    let state = state.borrow();
                    state
                        .receiver
                        .recv_timeout(deadline.saturating_duration_since(now))
                };
                match received {
                    Ok((id, result)) => deliver_fetch(ctx, state, id, result)?,
                    Err(RecvTimeoutError::Timeout) => {
                        return match failed {
                            Some(thrown) => Err(ctx.throw(thrown)),
                            None => Err(rquickjs::Error::WouldBlock),
                        };
                    }
                    Err(RecvTimeoutError::Disconnected) => {
                        return match failed {
                            Some(thrown) => Err(ctx.throw(thrown)),
                            None => Err(rquickjs::Error::WouldBlock),
                        };
                    }
                }
            }
            Err(error) => return Err(error),
        }
    }
}

fn deliver_fetch<'js>(
    ctx: &Ctx<'js>,
    state: &std::rc::Rc<RefCell<FetchState<'js>>>,
    id: u64,
    result: Result<ScriptFetchResponse, ScriptFetchError>,
) -> rquickjs::Result<()> {
    let target = {
        let mut state = state.borrow_mut();
        state.pending.remove(&id)
    };
    let Some((resolve, reject)) = target else {
        return Ok(());
    };
    match result {
        Ok(response) => {
            let value = response_value(ctx, response)?;
            resolve.call::<_, ()>((value,))?;
        }
        Err(error) => {
            reject.call::<_, ()>((error.to_string(),))?;
        }
    }
    Ok(())
}

fn install_console(ctx: &Ctx<'_>, console: Console) -> rquickjs::Result<()> {
    let lines = Cell::new(0usize);
    let log = move |level: String, text: rquickjs::CString<'_>| {
        if lines.replace(lines.get() + 1) >= MAX_CONSOLE_LINES {
            return;
        }
        let level = match level.as_str() {
            "debug" => Level::Debug,
            "warn" => Level::Warn,
            "error" => Level::Error,
            _ => Level::Info,
        };
        console(level, &console_line(text.as_bytes()));
    };
    ctx.globals()
        .set("__log", Function::new(ctx.clone(), log)?)?;
    ctx.eval::<(), _>(CONSOLE)
}

fn install_fetch<'js>(
    ctx: &Ctx<'js>,
    host: ScriptFetch,
    sender: Sender<(u64, Result<ScriptFetchResponse, ScriptFetchError>)>,
    state: std::rc::Rc<RefCell<FetchState<'js>>>,
) -> rquickjs::Result<()> {
    let function = Function::new(
        ctx.clone(),
        move |ctx: Ctx<'js>,
              url: String,
              options: Opt<Object<'js>>|
              -> rquickjs::Result<Value<'js>> {
            let request = parse_fetch_request(url, options);
            let (promise, resolve, reject) = ctx.promise()?;
            let request = match request {
                Ok(request) => request,
                Err(error) => {
                    reject.call::<_, ()>((error.to_string(),))?;
                    return Ok(promise.into_value());
                }
            };
            let future = host(request);
            let state = &state;
            let id = {
                let mut state = state.borrow_mut();
                let id = state.next_id;
                state.next_id += 1;
                state.pending.insert(id, (resolve, reject));
                id
            };
            let sender = sender.clone();
            let spawned = std::thread::Builder::new()
                .name("concord-profile-fetch".to_string())
                .spawn(move || {
                    let result = match block_on_until(future, Instant::now() + FETCH_TIMEOUT) {
                        Ok(result) => result,
                        Err(()) => Err(ScriptFetchError::new("the request timed out")),
                    };
                    let _ = sender.send((id, result));
                });
            if let Err(error) = spawned {
                state.borrow_mut().pending.remove(&id);
                return Err(rquickjs::Exception::throw_message(&ctx, &error.to_string()));
            }
            Ok(promise.into_value())
        },
    )?;
    ctx.globals().set("fetch", function)
}

fn parse_fetch_request<'js>(
    url: String,
    options: Opt<Object<'js>>,
) -> Result<ScriptFetchRequest, ScriptFetchError> {
    let mut method = None;
    let mut body = None;
    let mut referer = None;
    let mut headers = Vec::new();
    if let Some(options) = &options.0 {
        method = options.get::<_, String>("method").ok();
        body = options.get::<_, String>("body").ok();
        referer = options.get::<_, String>("referer").ok();
        if let Ok(values) = options.get::<_, Object<'_>>("headers") {
            for entry in values.props::<String, String>() {
                let (key, value) =
                    entry.map_err(|error| ScriptFetchError::new(error.to_string()))?;
                headers.push((key, value));
            }
        }
    }
    let method = method.unwrap_or_else(|| "GET".to_owned());
    if !method.eq_ignore_ascii_case("GET") && !method.eq_ignore_ascii_case("POST") {
        return Err(ScriptFetchError::new(format!(
            "unsupported method: {method}"
        )));
    }
    if let Some(referer) = referer
        && !headers
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("referer"))
    {
        headers.push(("Referer".to_owned(), referer));
    }
    Ok(ScriptFetchRequest {
        method: method.to_ascii_uppercase(),
        url,
        headers,
        body,
    })
}

fn response_value<'js>(
    ctx: &Ctx<'js>,
    response: ScriptFetchResponse,
) -> rquickjs::Result<Value<'js>> {
    let text = response.text.clone();
    let result = Object::new(ctx.clone())?;
    result.set("status", response.status)?;
    result.set("text", response.text)?;
    let parse_json = Function::new(
        ctx.clone(),
        move |ctx: Ctx<'js>| -> rquickjs::Result<Value<'js>> { ctx.json_parse(text.clone()) },
    )?;
    result.set("json", parse_json)?;
    Ok(result.into_value())
}

fn over_memory(limit: usize) -> String {
    format!("script ran out of memory (limit {} MiB)", limit >> 20)
}

fn out_of_memory(error: &CaughtError<'_>, limit: usize) -> Option<String> {
    let message = over_memory(limit);
    let message = match error {
        CaughtError::Exception(exception)
            if exception
                .get::<_, String>("name")
                .is_ok_and(|name| name == "InternalError")
                && exception.message().as_deref() == Some("out of memory") =>
        {
            message
        }
        // QuickJS throws null when it cannot even allocate the error.
        CaughtError::Value(value) if value.is_null() => message + ", or threw null",
        _ => return None,
    };
    Some(message)
}

fn describe(error: CaughtError<'_>, memory: usize) -> String {
    if let Some(message) = out_of_memory(&error, memory) {
        return message;
    }
    match error {
        CaughtError::Exception(exception) => {
            let message = exception.message().unwrap_or_else(|| exception.to_string());
            match exception.stack() {
                Some(stack) if !stack.trim().is_empty() => format!("{message}\n{}", stack.trim()),
                _ => message,
            }
        }
        other => other.to_string(),
    }
}

#[cfg(test)]
#[path = "script_tests.rs"]
mod tests;
