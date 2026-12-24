#pragma once

#include <cerrno>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

namespace ffsys {

enum class ErrorCode : int {
    kOk = 0,
    kNotFound = ENOENT,
    kAlreadyExists = EEXIST,
    kNotDirectory = ENOTDIR,
    kIsDirectory = EISDIR,
    kNotEmpty = ENOTEMPTY,
    kInvalidArgument = EINVAL,
    kPermissionDenied = EACCES,
    kCrossDevice = EXDEV,
    kBusy = EBUSY,
    kNoSpace = ENOSPC,
    kIoError = EIO,
    kConflict = EAGAIN,
    kStale = ESTALE,
    kNotSupported = ENOTSUP,
    kTimeout = ETIMEDOUT,
    kCrossRouteDenied = 1001,
    kChunkFrozen = 1002,
    kChunkFull = 1003,
    kOffsetConflict = 1004,
    kUnavailable = 1005,
    kLeaseExpired = 1006,
};

class Status {
public:
    Status() = default;
    Status(ErrorCode code, std::string message = {})
        : code_(code), message_(std::move(message)) {}

    static Status Ok() { return {}; }
    static Status Error(ErrorCode code, std::string message = {}) {
        return Status(code, std::move(message));
    }

    bool ok() const noexcept { return code_ == ErrorCode::kOk; }
    explicit operator bool() const noexcept { return ok(); }

    ErrorCode code() const noexcept { return code_; }
    int to_errno() const noexcept {
        switch (code_) {
            case ErrorCode::kOk:
                return 0;
            case ErrorCode::kCrossRouteDenied:
            case ErrorCode::kChunkFrozen:
            case ErrorCode::kOffsetConflict:
                return EIO;
            case ErrorCode::kChunkFull:
                return ENOSPC;
            case ErrorCode::kUnavailable:
                return EAGAIN;
            case ErrorCode::kLeaseExpired:
                return ESTALE;
            default:
                return static_cast<int>(code_);
        }
    }
    const std::string& message() const noexcept { return message_; }

private:
    ErrorCode code_ = ErrorCode::kOk;
    std::string message_;
};

template <typename T>
class Result {
public:
    Result(T value) : value_(std::move(value)) {}
    Result(Status status) : status_(std::move(status)) {
        if (status_.ok()) {
            status_ = Status::Error(ErrorCode::kInvalidArgument,
                                    "Result constructed with ok status but no value");
        }
    }

    bool ok() const noexcept { return status_.ok() && value_.has_value(); }
    explicit operator bool() const noexcept { return ok(); }

    const Status& status() const noexcept { return status_; }
    T& value() & {
        if (!ok()) throw std::logic_error("Result::value() on error: " + status_.message());
        return *value_;
    }
    const T& value() const& {
        if (!ok()) throw std::logic_error("Result::value() on error: " + status_.message());
        return *value_;
    }
    T&& value() && {
        if (!ok()) throw std::logic_error("Result::value() on error: " + status_.message());
        return std::move(*value_);
    }

private:
    Status status_ = Status::Ok();
    std::optional<T> value_;
};

}  // namespace ffsys
