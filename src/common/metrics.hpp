#pragma once

#include <arpa/inet.h>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <netinet/in.h>
#include <sstream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace ffsys::metrics {

// Lock-free fixed-bucket latency histogram (microseconds) for Prometheus exposition.
class LatencyHistogram {
public:
    static constexpr std::array<std::uint64_t, 6> kBoundsUs = {50, 200, 1000, 5000, 20000, 100000};

    void ObserveUs(std::uint64_t us) noexcept {
        for (std::size_t i = 0; i < kBoundsUs.size(); ++i) {
            if (us <= kBoundsUs[i]) {
                buckets_[i].fetch_add(1, std::memory_order_relaxed);
            }
        }
        buckets_[kBoundsUs.size()].fetch_add(1, std::memory_order_relaxed);  // +Inf
        sum_us_.fetch_add(us, std::memory_order_relaxed);
        count_.fetch_add(1, std::memory_order_relaxed);
    }

    std::uint64_t Count() const noexcept { return count_.load(std::memory_order_relaxed); }
    std::uint64_t SumUs() const noexcept { return sum_us_.load(std::memory_order_relaxed); }

    void RenderPrometheus(std::ostringstream& out,
                          const std::string& metric_name,
                          const std::string& op_label) const {
        for (std::size_t i = 0; i < kBoundsUs.size(); ++i) {
            out << metric_name << "_bucket{op=\"" << op_label << "\",le=\"" << kBoundsUs[i]
                << "\"} " << buckets_[i].load(std::memory_order_relaxed) << "\n";
        }
        out << metric_name << "_bucket{op=\"" << op_label << "\",le=\"+Inf\"} "
            << buckets_[kBoundsUs.size()].load(std::memory_order_relaxed) << "\n";
        out << metric_name << "_sum{op=\"" << op_label << "\"} " << SumUs() << "\n";
        out << metric_name << "_count{op=\"" << op_label << "\"} " << Count() << "\n";
    }

private:
    std::array<std::atomic<std::uint64_t>, kBoundsUs.size() + 1> buckets_{};
    std::atomic<std::uint64_t> sum_us_{0};
    std::atomic<std::uint64_t> count_{0};
};

// Process-wide lock-free observability registry exporting Prometheus text format.
class MetricsRegistry {
public:
    static MetricsRegistry& Global() {
        static MetricsRegistry instance;
        return instance;
    }

    std::atomic<std::uint64_t> meta_lookup_ops{0};
    std::atomic<std::uint64_t> meta_getattr_ops{0};
    std::atomic<std::uint64_t> meta_create_ops{0};
    std::atomic<std::uint64_t> meta_rename_ops{0};
    std::atomic<std::uint64_t> data_read_ops{0};
    std::atomic<std::uint64_t> data_write_ops{0};
    std::atomic<std::uint64_t> data_read_bytes{0};
    std::atomic<std::uint64_t> data_write_bytes{0};
    std::atomic<std::uint64_t> gc_deleted_blobs{0};
    std::atomic<std::uint64_t> rpc_errors{0};

    LatencyHistogram read_latency;
    LatencyHistogram write_latency;
    LatencyHistogram lookup_latency;

    std::string RenderPrometheusText() const {
        std::ostringstream out;
        out << "# HELP ffs_meta_ops_total Total FFS metadata operations.\n"
            << "# TYPE ffs_meta_ops_total counter\n"
            << "ffs_meta_ops_total{op=\"lookup\"} " << meta_lookup_ops.load(std::memory_order_relaxed) << "\n"
            << "ffs_meta_ops_total{op=\"getattr\"} " << meta_getattr_ops.load(std::memory_order_relaxed) << "\n"
            << "ffs_meta_ops_total{op=\"create\"} " << meta_create_ops.load(std::memory_order_relaxed) << "\n"
            << "ffs_meta_ops_total{op=\"rename\"} " << meta_rename_ops.load(std::memory_order_relaxed) << "\n"
            << "# HELP ffs_data_ops_total Total FFS data operations.\n"
            << "# TYPE ffs_data_ops_total counter\n"
            << "ffs_data_ops_total{op=\"read\"} " << data_read_ops.load(std::memory_order_relaxed) << "\n"
            << "ffs_data_ops_total{op=\"write\"} " << data_write_ops.load(std::memory_order_relaxed) << "\n"
            << "# HELP ffs_data_bytes_total Total FFS data bytes transferred.\n"
            << "# TYPE ffs_data_bytes_total counter\n"
            << "ffs_data_bytes_total{op=\"read\"} " << data_read_bytes.load(std::memory_order_relaxed) << "\n"
            << "ffs_data_bytes_total{op=\"write\"} " << data_write_bytes.load(std::memory_order_relaxed) << "\n"
            << "# HELP ffs_gc_deleted_blobs_total Total FStore blobs reclaimed by GC.\n"
            << "# TYPE ffs_gc_deleted_blobs_total counter\n"
            << "ffs_gc_deleted_blobs_total " << gc_deleted_blobs.load(std::memory_order_relaxed) << "\n"
            << "# HELP ffs_rpc_errors_total Total backend RPC/IO errors.\n"
            << "# TYPE ffs_rpc_errors_total counter\n"
            << "ffs_rpc_errors_total " << rpc_errors.load(std::memory_order_relaxed) << "\n"
            << "# HELP ffs_op_latency_us Operation latency histogram in microseconds.\n"
            << "# TYPE ffs_op_latency_us histogram\n";
        lookup_latency.RenderPrometheus(out, "ffs_op_latency_us", "lookup");
        read_latency.RenderPrometheus(out, "ffs_op_latency_us", "read");
        write_latency.RenderPrometheus(out, "ffs_op_latency_us", "write");
        return out.str();
    }
};

// Lightweight loopback HTTP /metrics server for Prometheus scraping (zero external deps).
class PrometheusHttpServer {
public:
    explicit PrometheusHttpServer(std::uint16_t port,
                                  MetricsRegistry& registry = MetricsRegistry::Global())
        : port_(port), registry_(registry) {}

    ~PrometheusHttpServer() { Stop(); }

    PrometheusHttpServer(const PrometheusHttpServer&) = delete;
    PrometheusHttpServer& operator=(const PrometheusHttpServer&) = delete;

    bool Start() {
        if (running_.exchange(true)) return true;
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (listen_fd_ < 0) {
            running_.store(false);
            return false;
        }
        int opt = 1;
        (void)::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(port_);
        if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
            ::listen(listen_fd_, 16) != 0) {
            ::close(listen_fd_);
            listen_fd_ = -1;
            running_.store(false);
            return false;
        }
        socklen_t len = sizeof(addr);
        if (::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len) == 0) {
            bound_port_ = ntohs(addr.sin_port);
        }
        server_thread_ = std::thread([this]() { ServeLoop(); });
        return true;
    }

    void Stop() {
        if (!running_.exchange(false)) return;
        if (listen_fd_ >= 0) {
            ::shutdown(listen_fd_, SHUT_RDWR);
            ::close(listen_fd_);
            listen_fd_ = -1;
        }
        if (server_thread_.joinable()) {
            server_thread_.join();
        }
    }

    std::uint16_t BoundPort() const noexcept { return bound_port_; }

private:
    void ServeLoop() {
        while (running_.load(std::memory_order_relaxed)) {
            sockaddr_in cli{};
            socklen_t clen = sizeof(cli);
            const int cfd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&cli), &clen);
            if (cfd < 0) {
                if (!running_.load(std::memory_order_relaxed)) break;
                continue;
            }
            char req_buf[512];
            (void)::recv(cfd, req_buf, sizeof(req_buf) - 1, 0);
            const std::string body = registry_.RenderPrometheusText();
            std::ostringstream resp;
            resp << "HTTP/1.1 200 OK\r\n"
                 << "Content-Type: text/plain; version=0.0.4\r\n"
                 << "Content-Length: " << body.size() << "\r\n"
                 << "Connection: close\r\n\r\n"
                 << body;
            const std::string wire = resp.str();
            (void)::send(cfd, wire.data(), wire.size(), 0);
            ::close(cfd);
        }
    }

    std::uint16_t port_ = 0;
    std::uint16_t bound_port_ = 0;
    MetricsRegistry& registry_;
    int listen_fd_ = -1;
    std::atomic<bool> running_{false};
    std::thread server_thread_;
};

}  // namespace ffsys::metrics
