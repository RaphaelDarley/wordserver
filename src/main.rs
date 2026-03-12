use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use axum::{
    Json, Router,
    extract::{Path, State},
    response::{
        Html, Sse,
        sse::{Event, KeepAlive},
    },
    routing::get,
};
use compact_str::CompactString;
use dashmap::DashMap;
use futures_util::Stream;
use serde::Serialize;
use tokio::sync::{
    mpsc::{self},
    watch,
};
use tokio_stream::{StreamExt as _, wrappers::WatchStream};

#[derive(Serialize, Clone)]
pub struct Entry {
    word: CompactString,
    count: u64,
}

pub struct WordState {
    full_state: DashMap<CompactString, Arc<AtomicU64>>,
    // top_cut: RwLock<BinaryHeap<Reverse<Entry>>>,
    cuttoff: AtomicU64,
    process_tx: mpsc::UnboundedSender<Entry>,
    watch_tx: watch::Sender<String>,
    watch_rx: watch::Receiver<String>,
}

impl WordState {
    pub fn init() -> Arc<WordState> {
        // this will be a bottleneck if there's a lot of traffic in the top 10. instead of a single bottle neck this state could be made
        // concurrently accessible, then the handlers could directly update the watch, there might also be something to do around patching
        // the json, if that is expensive
        let (process_tx, process_rx) = mpsc::unbounded_channel();
        let (watch_tx, watch_rx) = watch::channel("[]".to_string());
        let state = Arc::new(WordState {
            full_state: DashMap::new(),
            cuttoff: AtomicU64::new(0),
            process_tx,
            watch_tx,
            watch_rx,
        });
        tokio::spawn(Self::process(state.clone(), process_rx));
        state
    }

    pub async fn process(state: Arc<Self>, mut process_rx: mpsc::UnboundedReceiver<Entry>) {
        // let top_cut = BinaryHeap::<Reverse<Entry>>::new();
        // maintain ordered, largest first
        let mut top_cut: Vec<Entry> = vec![];
        while let Some(msg) = process_rx.recv().await {
            let mut found = false;
            for e in top_cut.iter_mut() {
                if e.word == msg.word {
                    e.count = msg.count;
                    found = true;
                }
            }
            if !found {
                top_cut.push(msg);
            }
            top_cut.sort_by(|a, b| b.count.cmp(&a.count));
            top_cut.truncate(10);

            let cuttoff = top_cut.last().map(|l| l.count).unwrap_or_default();
            state.cuttoff.store(cuttoff, Ordering::Relaxed);
            if let Err(_) = state
                .watch_tx
                .send(serde_json::to_string(&top_cut).unwrap())
            {
                return;
            };
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // initialize tracing
    tracing_subscriber::fmt::init();

    // build our application with a route
    let app = Router::new()
        .route("/", get(page_handler))
        .route("/stream", get(stream_handler))
        .route("/w/{word}", get(submission_handler))
        .with_state(WordState::init());

    // run our app with hyper, listening globally on port 3000
    let listener = tokio::net::TcpListener::bind("0.0.0.0:80").await.unwrap();

    axum::serve(listener, app).await?;
    Ok(())
}

pub async fn page_handler() -> Html<&'static str> {
    let page_source = include_str!("index.html");
    Html(page_source)
}

pub async fn submission_handler(
    State(wstate): State<Arc<WordState>>,
    Path(word): Path<CompactString>,
) -> Json<Entry> {
    let new_count = match wstate.full_state.get(&word) {
        Some(entry) => {
            entry
                .value()
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1
        }
        None => {
            wstate
                .full_state
                .insert(word.clone(), Arc::new(AtomicU64::new(1)));
            1
        }
    };
    // {"word":"w","count":4}

    // let cutoff = wstate.cuttoff.load(Ordering::Relaxed);

    let out = Entry {
        word,
        count: new_count,
    };

    // if new_count >= cutoff {
    // need to send regardless of cutoff when there are less than 10, easier to send all for now
    wstate.process_tx.send(out.clone()).unwrap();
    // }

    Json(out)
}

pub async fn stream_handler(
    State(wstate): State<Arc<WordState>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // let stream =
    // stream::repeat_with(|| Event::default().data(r#"[{"word": "kai", "count": 2000007}]"#))
    //     .map(Ok)
    //     .throttle(Duration::from_millis(10));

    // stream::iter(0..).map(
    //     |n| Event::default().data(format!(r#"[{{"word": "kai", "count": {n} }}]"#))
    // ).map(Ok)
    //     .throttle(Duration::from_millis(100));

    let stream = WatchStream::new(wstate.watch_rx.clone())
        .map(|s| Event::default().data(s))
        .map(Ok);

    Sse::new(stream).keep_alive(KeepAlive::default())
}
