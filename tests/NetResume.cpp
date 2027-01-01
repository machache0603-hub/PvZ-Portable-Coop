// SPDX-License-Identifier: LGPL-3.0-or-later
// Deterministic tests using the real client and relay frame handlers, without a
// socket, game assets, or a wall-clock wait for a long match.
#include "Net/NetSession.h"
#include "Net/RelayServer.h"
#include <cstdio>
#include <stdexcept>

namespace Net
{
static void Check(bool theResult, const char* theMessage)
{
	if (!theResult)
		throw std::runtime_error(theMessage);
}

struct ResumeTests
{
	static constexpr uint32_t BASE = 1000000;
	RelayServer mServer;
	RelayServer::Connection mPeer;
	NetSession mClient;

	static std::vector<uint8_t> CommandTurn(uint32_t theTurn, int theValue)
	{
		return Writer().U32(theTurn).U8(1).U8(0).U8(1).U8(theValue).mData;
	}

	ResumeTests()
	{
		auto& aRoom = mServer.mRooms["TEST"];
		aRoom = std::make_unique<RelayServer::Room>();
		aRoom->mCode = mClient.mCode = "TEST";
		aRoom->mStarted = true;
		aRoom->mSeed = mClient.mSeed = 123;
		aRoom->mStage = mClient.mStage = 3;
		aRoom->mPlayers[0].mToken = mClient.mToken = 1;
		aRoom->mPlayers[0].mName = mClient.mName = "A";
		aRoom->mTurn = BASE + 6;
		mClient.mPlayerId = 0;
		mClient.mState = NetSession::State::Playing;
		mClient.mTurn = mClient.mReceivedTurns = BASE;
	}

	void Reconnect()
	{
		mClient.Fail("test disconnect");
		mClient.SendJoin(mClient.mCode);
		ConsumeFrames(mClient.mOut, [&](int theType, Reader& theReader)
		{
			return mServer.HandleMessage(mPeer, theType, theReader);
		});
		mClient.mIn.swap(mPeer.mOut);
		mClient.ProcessInput();
	}

	void LongGame()
	{
		auto& aRoom = *mServer.mRooms.at("TEST");
		for (uint32_t i = 0; i < BASE; i += 10)
			aRoom.mLog.push_back({ i, CommandTurn(i, 1) });
		aRoom.mLog.push_back({ BASE, CommandTurn(BASE, 2) });
		aRoom.mLog.push_back({ BASE + 1, CommandTurn(BASE + 1, 3) });
		aRoom.mLog.push_back({ BASE + 4, CommandTurn(BASE + 4, 4) });
		AppendFrame(mClient.mIn, ServerMsg::Turn, CommandTurn(BASE, 2));
		AppendFrame(mClient.mIn, ServerMsg::Turn, CommandTurn(BASE + 1, 3));
		mClient.ProcessInput();
		std::vector<NetSession::TurnCommand> aCommands;
		Check(mClient.BeginTick(aCommands) && aCommands.at(0).mData.at(0) == 2, "opening command");
		mClient.BeginTick(aCommands);

		// Partially executed turn, one buffered turn and a cut TCP frame.
		mClient.mIn = { 8, 0, static_cast<uint8_t>(ServerMsg::Turn), 1 };
		mClient.Fail("test disconnect");
		Check(!mClient.CanPlay() && mClient.TicksToRun() == 0 && mClient.mIn.empty(), "freeze on loss");
		mClient.SendJoin(mClient.mCode);
		ConsumeFrames(mClient.mOut, [&](int theType, Reader& theReader)
		{
			return mServer.HandleMessage(mPeer, theType, theReader);
		});
		Check(mPeer.mOut.size() < 128, "old history was sent");
		std::printf("100000 historical command turns, %zu bytes returned including handshake\n", mPeer.mOut.size());
		for (auto aByte : mPeer.mOut)
		{
			mClient.mIn.push_back(aByte);
			mClient.ProcessInput();
			if (mClient.mReceivedTurns < aRoom.mTurn)
				Check(mClient.mReconnecting, "unfroze on a partial reply");
		}
		Check(mClient.CanPlay() && mClient.mLostCommands && mClient.mTurn == BASE, "board position");
		Check(mClient.BufferedTicks() == 6 * TICKS_PER_TURN - 2, "partial tick or empty range lost");
		std::vector<int> aValues;
		while (mClient.BufferedTicks())
			if (mClient.BeginTick(aCommands))
				for (const auto& aCommand : aCommands)
					aValues.push_back(aCommand.mData.at(0));
		Check(aValues == std::vector<int>{3, 4}, "duplicate or missing commands");
	}

	void OldRelay()
	{
		mClient.Fail("test disconnect");
		AppendFrame(mClient.mIn, ServerMsg::Started, Writer().U32(mClient.mSeed).U32(BASE + 2).mData);
		AppendFrame(mClient.mIn, ServerMsg::Turn, CommandTurn(0, 1));
		AppendFrame(mClient.mIn, ServerMsg::EmptyTurns, Writer().U32(1).U32(BASE).mData);
		AppendFrame(mClient.mIn, ServerMsg::Turn, CommandTurn(BASE + 1, 2));
		mClient.ProcessInput();
		Check(mClient.CanPlay() && mClient.BufferedTicks() == 2 * TICKS_PER_TURN, "v2 overlap");
		Check(mClient.mTurns.size() == 1 && mClient.mTurns.front().first == BASE + 1, "old log replayed");
	}

	void InterruptedResume()
	{
		// Lose the link again after decoding one turn of a longer reply.
		auto& aRoom = *mServer.mRooms.at("TEST");
		aRoom.mLog.push_back({ BASE, CommandTurn(BASE, 5) });
		aRoom.mLog.push_back({ BASE + 1, CommandTurn(BASE + 1, 6) });
		mClient.Fail("test disconnect");
		AppendFrame(mClient.mIn, ServerMsg::Started, Writer().U32(mClient.mSeed).U32(aRoom.mTurn).U32(BASE).mData);
		AppendFrame(mClient.mIn, ServerMsg::Turn, aRoom.mLog.front().mPayload);
		mClient.ProcessInput();
		Check(mClient.mReconnecting && mClient.mReceivedTurns == BASE + 1, "partial reply");
		for (int i = 0; i < 30; ++i)
			mClient.Fail("still offline");
		Reconnect();
		Check(mClient.CanPlay() && mClient.mTurns.size() == 2 && mClient.mReceivedTurns == BASE + 6, "repeat disconnect");
	}

	void AfterGracePeriod()
	{
		auto& aRoom = *mServer.mRooms.at("TEST");
		RelayServer::Connection aHost;
		aRoom.mPlayers[1].mConnection = &aHost;
		auto aNow = RelayServer::Clock::now();
		aRoom.mPlayers[0].mLostAt = aNow - std::chrono::seconds(61);
		aRoom.mNextTurnAt = aNow;
		mServer.UpdateRoom(aRoom, aNow);
		Check(aRoom.mPlayers[0].mLeft, "late player was not released");
		Reconnect();
		Check(mClient.CanPlay() && mClient.mTurns.size() == 1, "missing departure");
		mServer.UpdateRoom(aRoom, aRoom.mNextTurnAt);
		mClient.mIn.swap(mPeer.mOut);
		mClient.ProcessInput();
		Check(mClient.mTurns.size() == 2 &&
			mClient.mTurns[0].second.at(0).mData.at(0) == static_cast<int>(Command::PlayerLeft) &&
			mClient.mTurns[1].second.at(0).mData.at(0) == static_cast<int>(Command::PlayerJoined), "late return order");
	}

	static void Run()
	{
		ResumeTests().LongGame();
		ResumeTests().OldRelay();
		ResumeTests().InterruptedResume();
		ResumeTests().AfterGracePeriod();
		ResumeTests aCurrent;
		aCurrent.mServer.mRooms.at("TEST")->mTurn = BASE;
		aCurrent.Reconnect();
		Check(aCurrent.mClient.CanPlay() && !aCurrent.mClient.BufferedTicks(), "no missing turns");

		ResumeTests aPaused;
		auto& aRoom = *aPaused.mServer.mRooms.at("TEST");
		aRoom.mPausers.insert(1);
		aRoom.mTurn = BASE + 1;
		aPaused.Reconnect();
		Check(aPaused.mClient.mPauseReason == PauseReason::Player && aPaused.mClient.TicksToRun() == 1, "paused tail");

		ResumeTests aWrongGame;
		aWrongGame.mClient.mSeed++;
		aWrongGame.Reconnect();
		Check(aWrongGame.mClient.mState == NetSession::State::Failed && !aWrongGame.mPeer.mRoom, "changed game accepted");
		ResumeTests aFuture;
		aFuture.mClient.mReceivedTurns += 10;
		aFuture.Reconnect();
		Check(aFuture.mClient.mState == NetSession::State::Failed && !aFuture.mPeer.mRoom, "future offset accepted");
		ResumeTests aGap;
		AppendFrame(aGap.mClient.mIn, ServerMsg::Turn, CommandTurn(BASE + 1, 3));
		aGap.mClient.ProcessInput();
		Check(aGap.mClient.mState == NetSession::State::Failed, "missing turn accepted");
	}
};
}

int main()
{
	try { Net::ResumeTests::Run(); }
	catch (const std::exception& e) { std::fprintf(stderr, "%s\n", e.what()); return 1; }
	return 0;
}
