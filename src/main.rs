use eframe::egui;
use rfd::FileDialog;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use crossbeam_channel::{unbounded, Sender, Receiver};
use walkdir::WalkDir;
use memmap2::Mmap;
use std::fs::File;

#[derive(Debug, Clone)]
struct SearchResult {
    file_path: PathBuf,
    line_number: usize,
    line_content: String,
}

#[derive(Debug, Clone)]
enum SearchMessage {
    Progress {
        files_scanned: usize,
        files_found: usize,
        matches_found: usize,
    },
    Result(SearchResult),
    Finished {
        total_files: usize,
        total_matches: usize,
        elapsed_ms: u64,
    },
    Error(String),
}

struct SearchWorker {
    running: Arc<AtomicBool>,
    files_scanned: Arc<AtomicUsize>,
    files_found: Arc<AtomicUsize>,
    matches_found: Arc<AtomicUsize>,
    sender: Sender<SearchMessage>,
}

impl SearchWorker {
    fn new() -> (Self, Receiver<SearchMessage>) {
        let (sender, receiver) = unbounded();
        let worker = SearchWorker {
            running: Arc::new(AtomicBool::new(false)),
            files_scanned: Arc::new(AtomicUsize::new(0)),
            files_found: Arc::new(AtomicUsize::new(0)),
            matches_found: Arc::new(AtomicUsize::new(0)),
            sender,
        };
        (worker, receiver)
    }

    fn start_search(&mut self, folder: PathBuf, search_term: String, case_sensitive: bool) {
        if self.running.load(Ordering::Relaxed) {
            return;
        }

        self.running.store(true, Ordering::Relaxed);
        self.files_scanned.store(0, Ordering::Relaxed);
        self.files_found.store(0, Ordering::Relaxed);
        self.matches_found.store(0, Ordering::Relaxed);

        let running = self.running.clone();
        let files_scanned = self.files_scanned.clone();
        let files_found = self.files_found.clone();
        let matches_found = self.matches_found.clone();
        let sender = self.sender.clone();
        let start_time = std::time::Instant::now();

        std::thread::spawn(move || {
            let num_threads = num_cpus::get();
            let (file_tx, file_rx) = crossbeam_channel::unbounded();
            let (result_tx, result_rx) = crossbeam_channel::unbounded();

            let file_sender = file_tx.clone();
            let search_term_clone = search_term.clone();
            let running_clone = running.clone();
            let running_for_walker = running.clone();
            let files_scanned_clone = files_scanned.clone();
            let files_found_clone = files_found.clone();
            let matches_found_clone = matches_found.clone();
            let sender_clone = sender.clone();

            std::thread::spawn(move || {
                let walker = WalkDir::new(&folder)
                    .follow_links(false)
                    .same_file_system(true);

                for entry in walker {
                    if !running_for_walker.load(Ordering::Relaxed) {
                        break;
                    }

                    if let Ok(entry) = entry {
                        if entry.file_type().is_file() {
                            let path = entry.path().to_path_buf();
                            if is_text_file(&path) {
                                let _ = file_sender.send(path);
                            }
                        }
                    }
                }
                drop(file_sender);
            });

            let mut worker_handles = Vec::with_capacity(num_threads);
            for _ in 0..num_threads {
                let file_rx = file_rx.clone();
                let result_tx = result_tx.clone();
                let search_term = search_term_clone.clone();
                let running = running_clone.clone();
                let files_scanned = files_scanned_clone.clone();
                let files_found = files_found_clone.clone();
                let matches_found = matches_found_clone.clone();

                let handle = std::thread::spawn(move || {
                    for file_path in file_rx {
                        if !running.load(Ordering::Relaxed) {
                            break;
                        }

                        files_scanned.fetch_add(1, Ordering::Relaxed);

                        if let Ok(file) = File::open(&file_path) {
                            if let Ok(mmap) = unsafe { Mmap::map(&file) } {
                                let content = String::from_utf8_lossy(&mmap);
                                let file_matches = search_in_content(
                                    &content,
                                    &search_term,
                                    case_sensitive,
                                    &file_path,
                                );

                                if !file_matches.is_empty() {
                                    files_found.fetch_add(1, Ordering::Relaxed);
                                    for m in file_matches {
                                        matches_found.fetch_add(1, Ordering::Relaxed);
                                        let _ = result_tx.send(SearchMessage::Result(m));
                                    }
                                }
                            }
                        }
                    }
                });
                worker_handles.push(handle);
            }

            drop(result_tx);

            let progress_sender = sender_clone.clone();
            let files_scanned_progress = files_scanned_clone.clone();
            let files_found_progress = files_found_clone.clone();
            let matches_found_progress = matches_found_clone.clone();
            let running_progress = running_clone.clone();

            std::thread::spawn(move || {
                while running_progress.load(Ordering::Relaxed) {
                    std::thread::sleep(std::time::Duration::from_millis(100));
                    let _ = progress_sender.send(SearchMessage::Progress {
                        files_scanned: files_scanned_progress.load(Ordering::Relaxed),
                        files_found: files_found_progress.load(Ordering::Relaxed),
                        matches_found: matches_found_progress.load(Ordering::Relaxed),
                    });
                }
            });

            for msg in result_rx {
                let _ = sender_clone.send(msg);
            }

            for handle in worker_handles {
                let _ = handle.join();
            }

            let elapsed = start_time.elapsed().as_millis() as u64;
            let total_files = files_scanned_clone.load(Ordering::Relaxed);
            let total_matches = matches_found_clone.load(Ordering::Relaxed);

            running_clone.store(false, Ordering::Relaxed);

            let _ = sender_clone.send(SearchMessage::Finished {
                total_files,
                total_matches,
                elapsed_ms: elapsed,
            });
        });
    }

    fn stop(&self) {
        self.running.store(false, Ordering::Relaxed);
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    fn get_progress(&self) -> (usize, usize, usize) {
        (
            self.files_scanned.load(Ordering::Relaxed),
            self.files_found.load(Ordering::Relaxed),
            self.matches_found.load(Ordering::Relaxed),
        )
    }
}

fn is_text_file(path: &PathBuf) -> bool {
    if let Some(ext) = path.extension() {
        let ext_str = ext.to_string_lossy().to_lowercase();
        matches!(ext_str.as_str(),
            "txt" | "rs" | "toml" | "json" | "md" | "html" | "css" | "js" |
            "ts" | "tsx" | "jsx" | "py" | "c" | "cpp" | "h" | "hpp" | "go" |
            "java" | "kt" | "swift" | "rb" | "php" | "sh" | "bat" | "cmd" |
            "xml" | "yaml" | "yml" | "ini" | "cfg" | "conf" | "log" | "csv"
        )
    } else {
        false
    }
}

fn search_in_content(
    content: &str,
    search_term: &str,
    case_sensitive: bool,
    file_path: &PathBuf,
) -> Vec<SearchResult> {
    let mut results = Vec::new();
    let search_term = if case_sensitive {
        search_term.to_string()
    } else {
        search_term.to_lowercase()
    };

    for (line_num, line) in content.lines().enumerate() {
        let line_to_check = if case_sensitive {
            line
        } else {
            &line.to_lowercase()
        };

        if line_to_check.contains(&search_term) {
            results.push(SearchResult {
                file_path: file_path.clone(),
                line_number: line_num + 1,
                line_content: line.to_string(),
            });
        }
    }

    results
}

struct FastGrepApp {
    folder: Option<PathBuf>,
    search_term: String,
    case_sensitive: bool,
    results: Vec<SearchResult>,
    worker: SearchWorker,
    receiver: Receiver<SearchMessage>,
    is_searching: bool,
    files_scanned: usize,
    files_found: usize,
    matches_found: usize,
    total_files: usize,
    total_matches: usize,
    elapsed_ms: u64,
    show_finished: bool,
    selected_result: Option<usize>,
}

impl Default for FastGrepApp {
    fn default() -> Self {
        let (worker, receiver) = SearchWorker::new();
        Self {
            folder: None,
            search_term: String::new(),
            case_sensitive: false,
            results: Vec::new(),
            worker,
            receiver,
            is_searching: false,
            files_scanned: 0,
            files_found: 0,
            matches_found: 0,
            total_files: 0,
            total_matches: 0,
            elapsed_ms: 0,
            show_finished: false,
            selected_result: None,
        }
    }
}

impl eframe::App for FastGrepApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.process_messages();

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.heading("Fast Grep - Text Search Tool");
            ui.separator();

            ui.horizontal(|ui| {
                ui.label("Folder:");
                if let Some(ref folder) = self.folder {
                    ui.label(folder.to_string_lossy());
                } else {
                    ui.label("Not selected");
                }

                if ui.button("Select Folder").clicked() {
                    if let Some(folder) = FileDialog::new().pick_folder() {
                        self.folder = Some(folder);
                    }
                }
            });

            ui.horizontal(|ui| {
                ui.label("Search term:");
                ui.text_edit_singleline(&mut self.search_term);
                ui.checkbox(&mut self.case_sensitive, "Case Sensitive");

                let can_search = self.folder.is_some() && !self.search_term.is_empty() && !self.is_searching;

                if ui.add_enabled(can_search, egui::Button::new("Search")).clicked() {
                    self.start_search();
                }

                if ui.add_enabled(self.is_searching, egui::Button::new("Stop")).clicked() {
                    self.stop_search();
                }
            });

            ui.separator();

            if self.is_searching {
                ui.horizontal(|ui| {
                    ui.spinner();
                    ui.label(format!(
                        "Searching... Scanned {} files, found {} matching files, {} matching lines",
                        self.files_scanned, self.files_found, self.matches_found
                    ));
                });

                let progress = if self.total_files > 0 {
                    self.files_scanned as f32 / self.total_files as f32
                } else {
                    0.0
                };
                ui.add(egui::ProgressBar::new(progress).show_percentage());
            } else if self.show_finished {
                ui.horizontal(|ui| {
                    ui.label("✅ Search complete!");
                    ui.label(format!(
                        "Scanned {} files, found {} matching files, {} matching lines, took {:.2} seconds",
                        self.total_files, self.files_found, self.total_matches,
                        self.elapsed_ms as f64 / 1000.0
                    ));
                });
            }

            ui.separator();

            egui::ScrollArea::vertical()
                .max_height(ui.available_height() - 100.0)
                .show(ui, |ui| {
                    if self.results.is_empty() {
                        ui.label("No search results");
                    } else {
                        egui::Grid::new("results_grid")
                            .num_columns(3)
                            .spacing([10.0, 5.0])
                            .striped(true)
                            .show(ui, |ui| {
                                ui.label("File");
                                ui.label("Line");
                                ui.label("Content");
                                ui.end_row();

                                for (i, result) in self.results.iter().enumerate() {
                                    let is_selected = self.selected_result == Some(i);

                                    if ui.selectable_label(is_selected, result.file_path.to_string_lossy()).clicked() {
                                        self.selected_result = Some(i);
                                    }

                                    ui.label(result.line_number.to_string());
                                    ui.monospace(&result.line_content);
                                    ui.end_row();
                                }
                            });
                    }
                });

            ui.with_layout(egui::Layout::bottom_up(egui::Align::LEFT), |ui| {
                ui.horizontal(|ui| {
                    ui.label(format!("Total {} matches", self.results.len()));
                    if ui.button("Clear Results").clicked() {
                        self.results.clear();
                        self.show_finished = false;
                    }
                });
            });
        });

        ctx.request_repaint();
    }
}

impl FastGrepApp {
    fn process_messages(&mut self) {
        while let Ok(msg) = self.receiver.try_recv() {
            match msg {
                SearchMessage::Progress { files_scanned, files_found, matches_found } => {
                    self.files_scanned = files_scanned;
                    self.files_found = files_found;
                    self.matches_found = matches_found;
                }
                SearchMessage::Result(result) => {
                    self.results.push(result);
                }
                SearchMessage::Finished { total_files, total_matches, elapsed_ms } => {
                    self.is_searching = false;
                    self.total_files = total_files;
                    self.total_matches = total_matches;
                    self.elapsed_ms = elapsed_ms;
                    self.show_finished = true;
                }
                SearchMessage::Error(err) => {
                    eprintln!("Search error: {}", err);
                }
            }
        }
    }

    fn start_search(&mut self) {
        if let Some(ref folder) = self.folder {
            self.results.clear();
            self.is_searching = true;
            self.show_finished = false;
            self.total_files = 0;
            self.total_matches = 0;
            self.elapsed_ms = 0;
            self.files_scanned = 0;
            self.files_found = 0;
            self.matches_found = 0;

            self.worker.start_search(
                folder.clone(),
                self.search_term.clone(),
                self.case_sensitive,
            );
        }
    }

    fn stop_search(&mut self) {
        self.worker.stop();
        self.is_searching = false;
    }
}

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1000.0, 700.0]),
        ..Default::default()
    };

    eframe::run_native(
        "Fast Grep",
        options,
        Box::new(|_cc| Box::new(FastGrepApp::default())),
    )
}
