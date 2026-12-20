#include "smoke_observation.hpp"

#include <array>

#include <gtest/gtest.h>

namespace {
using namespace tickstream;
using namespace ts_smoke;

const std::array<std::string_view, 1> kEs{"ES"};
const std::array<std::string_view, 1> kNq{"NQ"};

constexpr ConnectionEvent kConnected{.phase = ConnectionEvent::Phase::Connected, .reason = {}};
constexpr ConnectionEvent kDisconnected{.phase = ConnectionEvent::Phase::Disconnected, .reason = {}};
constexpr Tick kTrade{.symbol = "ES", .price = 5000, .size = 2, .exch = {},
                      .ts = 1500000000, .raw = {}};

Welcome welcome_with(std::span<const std::string_view> symbols) {
  Welcome welcome{};
  welcome.subscribed = symbols;
  return welcome;
}

TEST(SmokeObservation, CapabilityAloneIsNotAnAcknowledgement) {
  Observation obs("ES");
  auto h = obs.handlers();
  h.on_connection(kConnected);
  Welcome welcome;
  welcome.has_caps = true;
  welcome.caps.ticks = true;
  welcome.subscribed = kNq;
  h.on_welcome(welcome);
  h.on_subscribed({.channel = "book", .symbols = kEs, .raw = {}});
  h.on_subscribed({.channel = "ticks", .symbols = kNq, .raw = {}});
  EXPECT_EQ(obs.result().status, Status::Unconfirmed);
}

TEST(SmokeObservation, ReportsTheTwoAcknowledgementSourcesWithoutMistakingEitherForData) {
  Observation obs("es");
  auto h = obs.handlers();
  h.on_connection(kConnected);
  h.on_welcome(welcome_with(kEs));
  EXPECT_EQ(obs.result().status, Status::NoTicks);
  EXPECT_TRUE(obs.result().welcome_subscribed);
  EXPECT_FALSE(obs.result().ticks_ack);
  h.on_subscribed({.channel = "ticks", .symbols = kEs, .raw = {}});
  EXPECT_EQ(obs.result().status, Status::NoTicks);
  EXPECT_TRUE(obs.result().ticks_ack);

  Observation ack_only("ES");
  auto ack = ack_only.handlers();
  ack.on_connection(kConnected);
  ack.on_welcome({});
  ack.on_subscribed({.channel = "ticks", .symbols = kEs, .raw = {}});
  EXPECT_EQ(ack_only.result().status, Status::NoTicks);
}

TEST(SmokeObservation, MatchingFuturesPrintCanConfirmWithoutAnAcknowledgement) {
  Observation obs("ES");
  auto h = obs.handlers();
  h.on_connection(kConnected);
  h.on_welcome({});
  auto quote_update = kTrade;
  quote_update.size = 0;
  h.on_tick(quote_update);
  EXPECT_EQ(obs.result().status, Status::Unconfirmed);
  h.on_tick(kTrade);
  EXPECT_EQ(obs.result().status, Status::Pass);
}

TEST(SmokeObservation, WrongSymbolCannotPassEvenAfterCorrectData) {
  Observation obs("ES");
  auto h = obs.handlers();
  h.on_connection(kConnected);
  h.on_welcome(welcome_with(kEs));
  auto misrouted = kTrade;
  misrouted.symbol = "NQ";
  h.on_tick(misrouted);
  h.on_tick(kTrade);
  EXPECT_EQ(obs.result().status, Status::UnexpectedSymbol);
}

TEST(SmokeObservation, BookNeedsItsOwnEvidenceOnlyWhenRequested) {
  Observation obs("ES", true);
  auto h = obs.handlers();
  h.on_connection(kConnected);
  h.on_welcome(welcome_with(kEs));
  h.on_tick(kTrade);
  EXPECT_EQ(obs.result().status, Status::Unconfirmed);
  h.on_subscribed({.channel = "book", .symbols = kEs, .raw = {}});
  EXPECT_EQ(obs.result().status, Status::NoBook);
  BookFrame book{};
  book.symbol = "ES";
  h.on_book(book);
  EXPECT_EQ(obs.result().status, Status::Pass);
  EXPECT_FALSE(static_cast<bool>(Observation("ES").handlers().on_book));
}

TEST(SmokeObservation, DistinguishesConnectionFailureFromPostOpenDisconnect) {
  Observation obs("ES");
  auto h = obs.handlers();
  EXPECT_EQ(obs.result().status, Status::ConnectFailed);
  h.on_connection(kDisconnected);
  EXPECT_EQ(obs.result().status, Status::ConnectFailed);

  Observation opened("ES");
  auto open = opened.handlers();
  open.on_connection(kConnected);
  EXPECT_EQ(opened.result().status, Status::MissingWelcome);
  auto closed = kDisconnected;
  closed.close_code = 4029;
  open.on_connection(closed);
  EXPECT_EQ(opened.result().status, Status::Disconnected);
  EXPECT_EQ(opened.result().close_code, 4029);
}

TEST(SmokeObservation, SubscriptionRejectionAndWarningsOverrideSuccess) {
  Observation rejected("ES");
  auto reject = rejected.handlers();
  reject.on_connection(kConnected);
  reject.on_welcome({});
  reject.on_error({.code = "plan_required", .message = "not for logs", .symbol = {},
                   .requires_plan = {}, .raw = {}});
  reject.on_connection(kDisconnected);
  EXPECT_EQ(rejected.result().status, Status::Rejected);

  Observation obs("ES");
  auto h = obs.handlers();
  h.on_connection(kConnected);
  h.on_welcome(welcome_with(kEs));
  h.on_tick(kTrade);
  EXPECT_EQ(obs.result({.parse_errors = 1}).status, Status::StreamQuality);
  EXPECT_EQ(obs.result({.handler_exceptions = 1}).status, Status::StreamQuality);
  h.on_warning({.code = "ticks_lagged", .dropped = 5, .raw = {}});
  EXPECT_EQ(obs.result().status, Status::Warning);
}

TEST(SmokeObservation, ArbitraryServerErrorDoesNotBecomeADiagnosticString) {
  Observation obs("ES");
  auto h = obs.handlers();
  h.on_error({.code = "untrusted text", .message = "untrusted body", .symbol = {},
              .requires_plan = {}, .raw = {}});
  EXPECT_EQ(obs.result().status, Status::StreamError);
  EXPECT_STREQ(obs.result().detail, "unrecognized_code");
}

TEST(SmokeObservation, CombinedExitCodesRequireDataFromEveryConnection) {
  EXPECT_EQ(exit_code(Status::Pass), 0);
  EXPECT_EQ(exit_code(Status::NoTicks), 3);
  EXPECT_EQ(exit_code(Status::NoBook), 3);
  EXPECT_EQ(exit_code(Status::Pass, Status::NoTicks), 3);
  EXPECT_EQ(exit_code(Status::NoTicks, Status::Rejected), 1);
  EXPECT_EQ(exit_code(Status::Unconfirmed, Status::NoTicks), 1);
}
}  // namespace
