#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <climits>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>

#include "inner_log.h"
#include "log_api.h"
#include "log_producer_client.h"
#include "log_producer_config.h"

namespace {

const char kProject[] = "shuizhao-demo-test";
const char kLogstore[] = "test";
const char kProducer1Topic[] = "producer-1";
const char kProducer2Topic[] = "producer-2";

volatile std::sig_atomic_t g_signal_stop = 0;
std::atomic<bool> g_verbose_success_callback{true};
std::mutex g_log_mutex;

struct AppOptions {
    std::string endpoint;
    std::string access_id;
    std::string access_key;
    std::string security_token;
    int logs_per_second = 100;
    int producer2_active_seconds = 60;
    int producer2_pause_ms = 1000;
    int producer2_cycles = 0;
    int total_seconds = 0;
    int send_thread_count = 2;
    bool cleanup_producer1 = false;
    bool verbose_success_callback = true;
};

struct ProducerRuntime {
    explicit ProducerRuntime(const std::string &producer_name,
                             const std::string &producer_topic,
                             int producer_generation)
        : name(producer_name),
          topic(producer_topic),
          generation(producer_generation) {}

    std::string name;
    std::string topic;
    int generation = 0;
    log_producer *producer = NULL;
    log_producer_client *client = NULL;
    std::atomic<bool> stop{false};
    std::atomic<unsigned long long> add_ok{0};
    std::atomic<unsigned long long> add_drop{0};
    std::atomic<unsigned long long> add_invalid{0};
    std::atomic<unsigned long long> add_other{0};
    std::atomic<unsigned long long> send_ok{0};
    std::atomic<unsigned long long> send_fail{0};
};

void handle_signal(int) {
    g_signal_stop = 1;
}

bool signal_stop_requested() {
    return g_signal_stop != 0;
}

std::string now_string() {
    const std::chrono::system_clock::time_point now =
        std::chrono::system_clock::now();
    const std::time_t now_time = std::chrono::system_clock::to_time_t(now);
    std::tm tm_value;
#ifdef _WIN32
    localtime_s(&tm_value, &now_time);
#else
    localtime_r(&now_time, &tm_value);
#endif

    char time_buf[32];
    std::strftime(time_buf, sizeof(time_buf), "%Y-%m-%d %H:%M:%S", &tm_value);
    const long long ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count() %
        1000;

    std::ostringstream os;
    os << time_buf << "." << std::setfill('0') << std::setw(3) << ms;
    return os.str();
}

void log_line(const char *level, const std::string &message) {
    std::lock_guard<std::mutex> lock(g_log_mutex);
    std::cout << now_string() << " [" << level << "] [tid "
              << std::this_thread::get_id() << "] " << message << std::endl;
}

#define DEMO_LOG(level, message_expr)                         \
    do {                                                      \
        std::ostringstream demo_log_os;                       \
        demo_log_os << message_expr;                          \
        log_line(level, demo_log_os.str());                   \
    } while (0)

const char *safe_cstr(const char *value) {
    return value == NULL ? "" : value;
}

std::string getenv_string(const char *name) {
    const char *value = std::getenv(name);
    return value == NULL ? std::string() : std::string(value);
}

bool parse_non_negative_int(const char *text, int *out) {
    if (text == NULL || *text == '\0') {
        return false;
    }

    errno = 0;
    char *end = NULL;
    const long value = std::strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value < 0 ||
        value > INT_MAX) {
        return false;
    }

    *out = static_cast<int>(value);
    return true;
}

bool parse_positive_int(const char *text, int *out) {
    if (!parse_non_negative_int(text, out)) {
        return false;
    }
    return *out > 0;
}

bool parse_env_int(const char *name, int *out, bool positive) {
    const std::string value = getenv_string(name);
    if (value.empty()) {
        return true;
    }
    return positive ? parse_positive_int(value.c_str(), out)
                    : parse_non_negative_int(value.c_str(), out);
}

bool env_flag_is_true(const char *name) {
    const std::string value = getenv_string(name);
    return value == "1" || value == "true" || value == "TRUE" ||
           value == "yes" || value == "YES" || value == "on" ||
           value == "ON";
}

void print_usage(const char *program_name) {
    std::cout
        << "Usage: " << program_name << " [options]\n"
        << "\n"
        << "Required by option or environment:\n"
        << "  --endpoint <endpoint>          or SLS_ENDPOINT\n"
        << "  --access-id <id>               or SLS_ACCESS_KEY_ID\n"
        << "  --access-key <secret>          or SLS_ACCESS_KEY_SECRET\n"
        << "\n"
        << "Optional:\n"
        << "  --security-token <token>       or SLS_SECURITY_TOKEN\n"
        << "  --total-seconds <n>            or SLS_TOTAL_SECONDS, 0 means infinite\n"
        << "  --producer2-cycles <n>         or SLS_PRODUCER2_CYCLES, 0 means infinite\n"
        << "  --producer2-active-seconds <n> or SLS_PRODUCER2_ACTIVE_SECONDS, default 60\n"
        << "  --producer2-pause-ms <n>       or SLS_PRODUCER2_PAUSE_MS, default 1000\n"
        << "  --logs-per-second <n>          or SLS_LOGS_PER_SECOND, default 100\n"
        << "  --send-thread-count <n>        or SLS_SEND_THREAD_COUNT, default 2\n"
        << "  --cleanup-producer1            destroy producer-1 on exit; default is no\n"
        << "  --quiet-success-callback       do not print successful send callbacks\n"
        << "  --help\n"
        << "\n"
        << "Fixed destination: project=" << kProject
        << ", logstore=" << kLogstore
        << ", topics=" << kProducer1Topic << "/" << kProducer2Topic << "\n";
}

bool load_options_from_env(AppOptions *options) {
    options->endpoint = getenv_string("SLS_ENDPOINT");
    options->access_id = getenv_string("SLS_ACCESS_KEY_ID");
    options->access_key = getenv_string("SLS_ACCESS_KEY_SECRET");
    options->security_token = getenv_string("SLS_SECURITY_TOKEN");
    options->cleanup_producer1 = env_flag_is_true("SLS_CLEANUP_PRODUCER1");

    return parse_env_int("SLS_TOTAL_SECONDS", &options->total_seconds, false) &&
           parse_env_int("SLS_PRODUCER2_CYCLES", &options->producer2_cycles,
                         false) &&
           parse_env_int("SLS_PRODUCER2_ACTIVE_SECONDS",
                         &options->producer2_active_seconds, true) &&
           parse_env_int("SLS_PRODUCER2_PAUSE_MS",
                         &options->producer2_pause_ms, false) &&
           parse_env_int("SLS_LOGS_PER_SECOND", &options->logs_per_second,
                         true) &&
           parse_env_int("SLS_SEND_THREAD_COUNT", &options->send_thread_count,
                         true);
}

bool parse_args(int argc, char **argv, AppOptions *options) {
    if (!load_options_from_env(options)) {
        std::cerr << "Invalid integer value in environment variables.\n";
        return false;
    }

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        const bool has_next = i + 1 < argc;
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            std::exit(0);
        } else if (arg == "--cleanup-producer1") {
            options->cleanup_producer1 = true;
        } else if (arg == "--quiet-success-callback") {
            options->verbose_success_callback = false;
        } else if (arg == "--endpoint" && has_next) {
            options->endpoint = argv[++i];
        } else if (arg == "--access-id" && has_next) {
            options->access_id = argv[++i];
        } else if (arg == "--access-key" && has_next) {
            options->access_key = argv[++i];
        } else if (arg == "--security-token" && has_next) {
            options->security_token = argv[++i];
        } else if (arg == "--total-seconds" && has_next) {
            if (!parse_non_negative_int(argv[++i], &options->total_seconds)) {
                std::cerr << "Invalid --total-seconds value.\n";
                return false;
            }
        } else if (arg == "--producer2-cycles" && has_next) {
            if (!parse_non_negative_int(argv[++i],
                                        &options->producer2_cycles)) {
                std::cerr << "Invalid --producer2-cycles value.\n";
                return false;
            }
        } else if (arg == "--producer2-active-seconds" && has_next) {
            if (!parse_positive_int(argv[++i],
                                    &options->producer2_active_seconds)) {
                std::cerr << "Invalid --producer2-active-seconds value.\n";
                return false;
            }
        } else if (arg == "--producer2-pause-ms" && has_next) {
            if (!parse_non_negative_int(argv[++i],
                                        &options->producer2_pause_ms)) {
                std::cerr << "Invalid --producer2-pause-ms value.\n";
                return false;
            }
        } else if (arg == "--logs-per-second" && has_next) {
            if (!parse_positive_int(argv[++i], &options->logs_per_second)) {
                std::cerr << "Invalid --logs-per-second value.\n";
                return false;
            }
        } else if (arg == "--send-thread-count" && has_next) {
            if (!parse_positive_int(argv[++i], &options->send_thread_count)) {
                std::cerr << "Invalid --send-thread-count value.\n";
                return false;
            }
        } else {
            std::cerr << "Unknown or incomplete option: " << arg << "\n";
            return false;
        }
    }

    if (options->endpoint.empty() || options->access_id.empty() ||
        options->access_key.empty()) {
        std::cerr << "Missing endpoint/access id/access key.\n";
        return false;
    }

    return true;
}

void on_send_done(const char *config_name,
                  log_producer_result result,
                  size_t log_bytes,
                  size_t compressed_bytes,
                  const char *req_id,
                  const char *message,
                  const unsigned char *raw_buffer,
                  void *user_param) {
    (void)raw_buffer;
    ProducerRuntime *runtime = static_cast<ProducerRuntime *>(user_param);
    const char *producer_name = runtime == NULL ? "unknown" : runtime->name.c_str();

    if (result == LOG_PRODUCER_OK) {
        const unsigned long long total =
            runtime == NULL ? 0 : runtime->send_ok.fetch_add(1) + 1;
        if (g_verbose_success_callback.load()) {
            DEMO_LOG("DEBUG", producer_name << " send callback OK"
                                            << ", config=" << safe_cstr(config_name)
                                            << ", log_bytes=" << log_bytes
                                            << ", compressed_bytes="
                                            << compressed_bytes
                                            << ", request_id=" << safe_cstr(req_id)
                                            << ", total_send_ok=" << total);
        }
    } else {
        const unsigned long long total =
            runtime == NULL ? 0 : runtime->send_fail.fetch_add(1) + 1;
        DEMO_LOG("ERROR", producer_name << " send callback failed"
                                        << ", config=" << safe_cstr(config_name)
                                        << ", result=" << result
                                        << ", log_bytes=" << log_bytes
                                        << ", compressed_bytes="
                                        << compressed_bytes
                                        << ", request_id=" << safe_cstr(req_id)
                                        << ", message=" << safe_cstr(message)
                                        << ", total_send_fail=" << total);
    }
}

void record_add_result(ProducerRuntime *runtime, log_producer_result result) {
    if (result == LOG_PRODUCER_OK) {
        runtime->add_ok.fetch_add(1);
    } else if (result == LOG_PRODUCER_DROP_ERROR) {
        runtime->add_drop.fetch_add(1);
    } else if (result == LOG_PRODUCER_INVALID) {
        runtime->add_invalid.fetch_add(1);
    } else {
        runtime->add_other.fetch_add(1);
    }
}

unsigned long long epoch_ms() {
    return static_cast<unsigned long long>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count());
}

void writer_loop(ProducerRuntime *runtime, const AppOptions *options) {
    const int logs_per_second = options->logs_per_second;
    const std::chrono::microseconds interval(1000000 / logs_per_second);
    const std::string generation = std::to_string(runtime->generation);
    std::ostringstream thread_id_stream;
    thread_id_stream << std::this_thread::get_id();
    const std::string thread_id = thread_id_stream.str();

    unsigned long long sequence = 0;
    unsigned long long last_ok = 0;
    unsigned long long last_drop = 0;
    unsigned long long last_invalid = 0;
    unsigned long long last_other = 0;
    std::chrono::steady_clock::time_point next_send =
        std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point next_report =
        std::chrono::steady_clock::now() + std::chrono::seconds(1);

    DEMO_LOG("INFO", runtime->name << " writer started"
                                   << ", topic=" << runtime->topic
                                   << ", generation=" << runtime->generation
                                   << ", logs_per_second=" << logs_per_second);

    while (!runtime->stop.load() && !signal_stop_requested()) {
        const std::string sequence_text = std::to_string(sequence++);
        const std::string timestamp_text = std::to_string(epoch_ms());

        const log_producer_result result = log_producer_client_add_log(
            runtime->client, 18,
            "project", kProject,
            "logstore", kLogstore,
            "topic", runtime->topic.c_str(),
            "producer", runtime->name.c_str(),
            "generation", generation.c_str(),
            "sequence", sequence_text.c_str(),
            "thread_id", thread_id.c_str(),
            "message", "producer stability demo log",
            "timestamp_ms", timestamp_text.c_str());

        record_add_result(runtime, result);

        const std::chrono::steady_clock::time_point now =
            std::chrono::steady_clock::now();
        if (now >= next_report) {
            const unsigned long long ok = runtime->add_ok.load();
            const unsigned long long drop = runtime->add_drop.load();
            const unsigned long long invalid = runtime->add_invalid.load();
            const unsigned long long other = runtime->add_other.load();
            DEMO_LOG("INFO", runtime->name << " add summary"
                                           << ", topic=" << runtime->topic
                                           << ", generation="
                                           << runtime->generation
                                           << ", ok_delta=" << (ok - last_ok)
                                           << ", drop_delta="
                                           << (drop - last_drop)
                                           << ", invalid_delta="
                                           << (invalid - last_invalid)
                                           << ", other_delta="
                                           << (other - last_other)
                                           << ", ok_total=" << ok
                                           << ", drop_total=" << drop
                                           << ", invalid_total=" << invalid
                                           << ", other_total=" << other);
            last_ok = ok;
            last_drop = drop;
            last_invalid = invalid;
            last_other = other;
            next_report = now + std::chrono::seconds(1);
        }

        next_send += interval;
        const std::chrono::steady_clock::time_point after_add =
            std::chrono::steady_clock::now();
        if (after_add < next_send) {
            std::this_thread::sleep_until(next_send);
        } else {
            next_send = after_add;
        }
    }

    DEMO_LOG("INFO", runtime->name << " writer stopping"
                                   << ", topic=" << runtime->topic
                                   << ", generation=" << runtime->generation
                                   << ", ok_total="
                                   << runtime->add_ok.load()
                                   << ", drop_total="
                                   << runtime->add_drop.load()
                                   << ", invalid_total="
                                   << runtime->add_invalid.load()
                                   << ", other_total="
                                   << runtime->add_other.load());
}

bool create_runtime_producer(ProducerRuntime *runtime,
                             const AppOptions &options) {
    DEMO_LOG("INFO", runtime->name << " create producer begin"
                                   << ", topic=" << runtime->topic
                                   << ", generation=" << runtime->generation
                                   << ", project=" << kProject
                                   << ", logstore=" << kLogstore
                                   << ", endpoint=" << options.endpoint);

    log_producer_config *config = create_log_producer_config();
    if (config == NULL) {
        DEMO_LOG("ERROR", runtime->name << " create config failed");
        return false;
    }

    log_producer_config_set_endpoint(config, options.endpoint.c_str());
    log_producer_config_set_project(config, kProject);
    log_producer_config_set_logstore(config, kLogstore);
    log_producer_config_set_access_id(config, options.access_id.c_str());
    log_producer_config_set_access_key(config, options.access_key.c_str());
    if (!options.security_token.empty()) {
        log_producer_config_reset_security_token(config,
                                                 options.access_id.c_str(),
                                                 options.access_key.c_str(),
                                                 options.security_token.c_str());
    }

    log_producer_config_set_topic(config, runtime->topic.c_str());
    log_producer_config_set_source(config, runtime->name.c_str());
    log_producer_config_add_tag(config, "demo", "producer_stability_demo");
    log_producer_config_add_tag(config, "producer_name", runtime->name.c_str());
    log_producer_config_add_tag(config, "topic", runtime->topic.c_str());

    log_producer_config_set_packet_log_bytes(config, 4 * 1024 * 1024);
    log_producer_config_set_packet_log_count(config, options.logs_per_second);
    log_producer_config_set_packet_timeout(config, 1000);
    log_producer_config_set_max_buffer_limit(config, 64 * 1024 * 1024);
    log_producer_config_set_log_queue_size(config, 1024);
    log_producer_config_set_send_thread_count(config, options.send_thread_count);
    log_producer_config_set_connect_timeout_sec(config, 10);
    log_producer_config_set_send_timeout_sec(config, 15);
    log_producer_config_set_destroy_flusher_wait_sec(config, 30);
    log_producer_config_set_destroy_sender_wait_sec(config, 30);

    runtime->producer = create_log_producer(config, on_send_done, runtime);
    if (runtime->producer == NULL) {
        DEMO_LOG("ERROR", runtime->name << " create producer failed");
        destroy_log_producer_config(config);
        return false;
    }

    runtime->client = get_log_producer_client(runtime->producer, NULL);
    if (runtime->client == NULL) {
        DEMO_LOG("ERROR", runtime->name << " get producer client failed");
        destroy_log_producer(runtime->producer);
        runtime->producer = NULL;
        return false;
    }

    runtime->stop.store(false);
    DEMO_LOG("INFO", runtime->name << " create producer done"
                                   << ", producer_ptr=" << runtime->producer
                                   << ", client_ptr=" << runtime->client);
    return true;
}

void stop_and_join_writer(ProducerRuntime *runtime, std::thread *writer) {
    runtime->stop.store(true);
    if (writer->joinable()) {
        writer->join();
    }
}

void destroy_runtime_producer(ProducerRuntime *runtime) {
    if (runtime->producer == NULL) {
        return;
    }

    DEMO_LOG("INFO", runtime->name << " destroy producer begin"
                                   << ", topic=" << runtime->topic
                                   << ", generation=" << runtime->generation
                                   << ", producer_ptr=" << runtime->producer);
    destroy_log_producer(runtime->producer);
    runtime->producer = NULL;
    runtime->client = NULL;
    DEMO_LOG("INFO", runtime->name << " destroy producer done"
                                   << ", topic=" << runtime->topic
                                   << ", generation=" << runtime->generation);
}

bool total_time_expired(const AppOptions &options,
                        const std::chrono::steady_clock::time_point &start) {
    if (options.total_seconds <= 0) {
        return false;
    }
    return std::chrono::steady_clock::now() - start >=
           std::chrono::seconds(options.total_seconds);
}

void interruptible_sleep_ms(int sleep_ms) {
    const std::chrono::steady_clock::time_point end =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(sleep_ms);
    while (!signal_stop_requested() && std::chrono::steady_clock::now() < end) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}

int run_demo(const AppOptions &options) {
    g_verbose_success_callback.store(options.verbose_success_callback);
    aos_log_set_level(AOS_LOG_DEBUG);

    DEMO_LOG("INFO", "demo starting"
                         << ", project=" << kProject
                         << ", logstore=" << kLogstore
                         << ", producer1_topic=" << kProducer1Topic
                         << ", producer2_topic=" << kProducer2Topic
                         << ", producer2_active_seconds="
                         << options.producer2_active_seconds
                         << ", producer2_pause_ms="
                         << options.producer2_pause_ms
                         << ", producer2_cycles=" << options.producer2_cycles
                         << ", total_seconds=" << options.total_seconds
                         << ", cleanup_producer1="
                         << (options.cleanup_producer1 ? "true" : "false"));

    if (log_producer_env_init() != LOG_PRODUCER_OK) {
        DEMO_LOG("ERROR", "log_producer_env_init failed");
        return 1;
    }
    DEMO_LOG("INFO", "log_producer_env_init done");

    ProducerRuntime producer1("producer-1", kProducer1Topic, 1);
    if (!create_runtime_producer(&producer1, options)) {
        log_producer_env_destroy();
        return 1;
    }

    std::thread producer1_writer(writer_loop, &producer1, &options);
    const std::chrono::steady_clock::time_point start =
        std::chrono::steady_clock::now();
    int cycle = 0;
    int exit_code = 0;

    while (!signal_stop_requested() &&
           (options.producer2_cycles <= 0 ||
            cycle < options.producer2_cycles) &&
           !total_time_expired(options, start)) {
        ++cycle;
        ProducerRuntime producer2("producer-2", kProducer2Topic, cycle);
        if (!create_runtime_producer(&producer2, options)) {
            exit_code = 1;
            break;
        }

        DEMO_LOG("INFO", "producer-2 cycle " << cycle
                                             << " writer phase begin");
        std::thread producer2_writer(writer_loop, &producer2, &options);

        const std::chrono::steady_clock::time_point active_end =
            std::chrono::steady_clock::now() +
            std::chrono::seconds(options.producer2_active_seconds);
        while (!signal_stop_requested() &&
               std::chrono::steady_clock::now() < active_end &&
               !total_time_expired(options, start)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }

        DEMO_LOG("INFO", "producer-2 cycle " << cycle
                                             << " stopping writer before destroy");
        stop_and_join_writer(&producer2, &producer2_writer);
        DEMO_LOG("INFO", "producer-2 cycle " << cycle
                                             << " writer joined; destroy next");
        destroy_runtime_producer(&producer2);

        if (signal_stop_requested() || total_time_expired(options, start)) {
            break;
        }

        if (options.producer2_pause_ms > 0) {
            DEMO_LOG("INFO", "producer-2 cycle " << cycle
                                                 << " pause before recreate"
                                                 << ", pause_ms="
                                                 << options.producer2_pause_ms);
            interruptible_sleep_ms(options.producer2_pause_ms);
        }
    }

    DEMO_LOG("INFO", "main loop exiting; stopping producer-1 writer");
    stop_and_join_writer(&producer1, &producer1_writer);

    if (options.cleanup_producer1) {
        DEMO_LOG("WARN", "cleanup_producer1 enabled; destroying producer-1 on exit");
        destroy_runtime_producer(&producer1);
        log_producer_env_destroy();
        DEMO_LOG("INFO", "log_producer_env_destroy done");
    } else {
        DEMO_LOG("WARN", "producer-1 intentionally not destroyed on exit");
        DEMO_LOG("WARN", "log_producer_env_destroy skipped because producer-1 is still alive");
    }

    DEMO_LOG("INFO", "demo stopped");
    return exit_code;
}

}  // namespace

int main(int argc, char **argv) {
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    AppOptions options;
    if (!parse_args(argc, argv, &options)) {
        print_usage(argv[0]);
        return 2;
    }

    return run_demo(options);
}
