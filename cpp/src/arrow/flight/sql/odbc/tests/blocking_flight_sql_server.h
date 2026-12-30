// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include "arrow/flight/api.h"
#include "arrow/flight/sql/server.h"
#include "arrow/testing/gtest_util.h"

#include <condition_variable>
#include <memory>
#include <mutex>

namespace arrow::flight::sql::odbc {

class BlockingDoGetFlightSqlServer;

// Wraps a FlightDataStream so its first Next() call blocks until released.
class BlockingFlightDataStream : public FlightDataStream {
 public:
  BlockingFlightDataStream(std::unique_ptr<FlightDataStream> inner,
                           BlockingDoGetFlightSqlServer* server)
      : inner_(std::move(inner)), server_(server) {}

  std::shared_ptr<Schema> schema() override { return inner_->schema(); }
  arrow::Result<FlightPayload> GetSchemaPayload() override {
    return inner_->GetSchemaPayload();
  }
  arrow::Result<FlightPayload> Next() override;
  Status Close() override { return inner_->Close(); }

 private:
  std::unique_ptr<FlightDataStream> inner_;
  BlockingDoGetFlightSqlServer* server_;
  bool blocked_once_ = false;
};

// A Flight SQL server, used only for `TestSQLCancelDuringFetch`,
// that always returns the same single-row result and can withhold that
// row until released.
//
// DoGetPreparedStatement() itself always returns immediately; when armed, it
// returns a stream whose first Next() call blocks (after the schema has
// already been sent), which is what lets a test observe an in-progress fetch.
class BlockingDoGetFlightSqlServer : public FlightSqlServerBase {
 public:
  static arrow::Result<std::shared_ptr<BlockingDoGetFlightSqlServer>> Create() {
    return std::make_shared<BlockingDoGetFlightSqlServer>();
  }

  // The single-column schema every query returns, regardless of its SQL text.
  static std::shared_ptr<Schema> RowSchema() { return schema({field("x", int32())}); }

  // Arms the next returned stream's first Next() call to block until
  // ReleaseBlockedFetch().
  void ArmBlockOnNextFetch() {
    std::lock_guard<std::mutex> lock(mutex_);
    armed_ = true;
  }

  // Waits until the armed stream's first Next() call has reached the block
  // point. Returns false on timeout.
  bool WaitUntilFetchBlocked(std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    return cv_.wait_for(lock, timeout, [this] { return blocked_; });
  }

  // Releases a paused fetch. It always sets `released_`, even if no fetch is
  // currently blocked. If called early, the next fetch proceeds without blocking.
  void ReleaseBlockedFetch() {
    std::lock_guard<std::mutex> lock(mutex_);
    released_ = true;
    cv_.notify_all();
  }

  // SQLExecDirect() always prepares then executes, so only the prepared-statement
  // RPCs below are ever used.
  arrow::Result<ActionCreatePreparedStatementResult> CreatePreparedStatement(
      const ServerCallContext& context,
      const ActionCreatePreparedStatementRequest& request) override {
    return ActionCreatePreparedStatementResult{RowSchema(), arrow::schema({}),
                                               "single-row"};
  }

  Status ClosePreparedStatement(
      const ServerCallContext& context,
      const ActionClosePreparedStatementRequest& request) override {
    return Status::OK();
  }

  arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoPreparedStatement(
      const ServerCallContext& context, const PreparedStatementQuery& command,
      const FlightDescriptor& descriptor) override {
    std::vector<FlightEndpoint> endpoints{
        FlightEndpoint{Ticket{descriptor.cmd}, {}, std::nullopt, ""}};
    ARROW_ASSIGN_OR_RAISE(
        auto info, FlightInfo::Make(*RowSchema(), descriptor, endpoints, 1, -1, false));
    return std::make_unique<FlightInfo>(std::move(info));
  }

  arrow::Result<std::unique_ptr<FlightDataStream>> DoGetPreparedStatement(
      const ServerCallContext& context, const PreparedStatementQuery& command) override {
    auto batch = RecordBatchFromJSON(RowSchema(), "[[1]]");
    ARROW_ASSIGN_OR_RAISE(auto reader,
                          arrow::RecordBatchReader::Make({batch}, RowSchema()));
    std::unique_ptr<FlightDataStream> stream =
        std::make_unique<RecordBatchStream>(reader);

    bool should_block;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      should_block = armed_;
      armed_ = false;
    }
    if (!should_block) {
      return stream;
    }
    return std::make_unique<BlockingFlightDataStream>(std::move(stream), this);
  }

  // Called by BlockingFlightDataStream's first Next() call.
  void BlockUntilReleased() {
    std::unique_lock<std::mutex> lock(mutex_);
    blocked_ = true;
    cv_.notify_all();
    cv_.wait(lock, [this] { return released_; });
    blocked_ = false;
    released_ = false;
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool armed_ = false;
  bool blocked_ = false;
  bool released_ = false;
};

inline arrow::Result<FlightPayload> BlockingFlightDataStream::Next() {
  if (!blocked_once_) {
    blocked_once_ = true;
    server_->BlockUntilReleased();
  }
  return inner_->Next();
}

}  // namespace arrow::flight::sql::odbc
