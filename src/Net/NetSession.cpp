/*
 * Copyright (C) 2026 Zhou Qiankang <wszqkzqk@qq.com>
 *
 * SPDX-License-Identifier: LGPL-3.0-or-later
 *
 * This file is part of PvZ-Portable.
 *
 * PvZ-Portable is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Lesser General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * PvZ-Portable is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with PvZ-Portable. If not, see <https://www.gnu.org/licenses/>.
 */

#include "NetSession.h"
#include "RelayServer.h"
#include <algorithm>

using namespace Net;

static constexpr auto CONNECT_TIMEOUT = std::chrono::seconds(10);
static constexpr auto MAX_RETRY_DELAY = std::chrono::milliseconds(4000);
static constexpr int JITTER_TURNS = 2;	// refill to this many turns after running dry

NetSession::NetSession() = default;

NetSession::~NetSession()
{
	if (mState == State::Playing && !mReconnecting && mSocket != INVALID)
	{
		AppendFrame(mOut, ClientMsg::Leave, {});
		Send(mSocket, mOut.data(), mOut.size());
		FinishSending(mSocket);
	}
	Close(mSocket);
}

void NetSession::Fail(const std::string& theError, bool theMayReconnect)
{
	if (mState == State::Playing && theMayReconnect)
	{
		// Discard only transport bytes. The board, partially played turn and
		// fully decoded queue belong to the same simulation after reconnect.
		Close(mSocket);
		mSocket = INVALID;
		mIn.clear();
		mOut.clear();
		mReconnecting = true;
		mResumeTarget.reset();
		mNextRetry = std::chrono::steady_clock::now() + mRetryDelay;
		mRetryDelay = std::min(mRetryDelay * 2, MAX_RETRY_DELAY);
		return;
	}
	mReconnecting = false;
	mState = State::Failed;
	if (mError.empty())
		mError = theError;
	Close(mSocket);
}

bool NetSession::Open(const std::string& theHost, uint16_t thePort)
{
	if (!Startup())
	{
		Fail("网络无法使用");
		return false;
	}
	mSocket = Connect(theHost.empty() ? "127.0.0.1" : theHost, thePort);
	mConnectDeadline = std::chrono::steady_clock::now() + CONNECT_TIMEOUT;
	if (mSocket == INVALID)
	{
		Fail("找不到主机");
		return false;
	}
	return true;
}

void NetSession::SendJoin(const std::string& theCode)
{
	Writer aJoin;
	aJoin.U8(PROTOCOL_VERSION).Str(mBuild).Str(theCode).Str(mName).U32(mToken);
	if (mReconnecting)
		aJoin.U32(mSeed).U32(mReceivedTurns);
	AppendFrame(mOut, ClientMsg::Join, aJoin.mData);
}

bool NetSession::Create(const std::string& theHost, uint16_t thePort, const std::string& theBuild, const std::string& theName, int theStage, int theMaxPlayers)
{
	if (theHost.empty())
	{
		mLocalServer = std::make_unique<RelayServer>();
		if (!mLocalServer->RunInThread(thePort))
		{
			Fail("端口被占用，无法开房");
			return false;
		}
	}
	mHost = theHost;
	mPort = thePort;
	mBuild = theBuild;
	mName = theName;
	if (!Open(theHost, thePort))
		return false;
	AppendFrame(mOut, ClientMsg::Create, Writer().U8(PROTOCOL_VERSION).Str(theBuild).U8(theStage).U8(theMaxPlayers).Str(theName).mData);
	return true;
}

bool NetSession::Join(const std::string& theHost, uint16_t thePort, const std::string& theBuild, const std::string& theName, const std::string& theCode)
{
	mHost = theHost;
	mPort = thePort;
	mBuild = theBuild;
	mName = theName;
	if (!Open(theHost, thePort))
		return false;
	SendJoin(theCode);
	return true;
}

void NetSession::Update()
{
	if (mState == State::Failed)
		return;
	const auto aNow = std::chrono::steady_clock::now();
	if (mSocket == INVALID || aNow - mLastUpdate > std::chrono::seconds(1))
		mLastHeard = aNow;	// not connected, or this program itself stood still
	mLastUpdate = aNow;
	if (mSocket == INVALID)
	{
		if (!mReconnecting || aNow < mNextRetry)
			return;
		if (!Open(mHost, mPort))
			return;
		SendJoin(mCode);
	}
	if ((mState == State::Connecting || mReconnecting) && aNow > mConnectDeadline)
	{
		Fail("连接超时");
		return;
	}

	std::vector<PollItem> anItems{ { mSocket, !mOut.empty() } };
	Poll(anItems, 0);
	if (anItems[0].mFailed)
	{
		Fail(mState == State::Connecting ? "无法连接到主机" : "与主机的连接已断开");
		return;
	}
	if (anItems[0].mReadable)
	{
		uint8_t aBuffer[16384];
		int aSize;
		while ((aSize = Receive(mSocket, aBuffer, sizeof(aBuffer))) > 0)
		{
			mIn.insert(mIn.end(), aBuffer, aBuffer + aSize);
			mLastHeard = aNow;
			mConnectDeadline = aNow + CONNECT_TIMEOUT;
		}
		ProcessInput();
		if (aSize < 0 && mState != State::Failed)
			Fail("与主机的连接已断开");
	}
	if (mSocket != INVALID && mState != State::Connecting && !mReconnecting)
	{
		if (aNow - mLastHeard > std::chrono::milliseconds(SILENCE_MS))
		{
			Fail("与主机的连接已断开");
			return;
		}
		if (aNow - mLastPing > std::chrono::milliseconds(PING_MS))
		{
			mLastPing = aNow;
			AppendFrame(mOut, ClientMsg::Ping, {});
		}
	}
	if (mSocket != INVALID && anItems[0].mWritable && !mOut.empty())
	{
		const int aSize = Send(mSocket, mOut.data(), mOut.size());
		if (aSize < 0)
			Fail("与主机的连接已断开");
		else
			mOut.erase(mOut.begin(), mOut.begin() + aSize);
	}
}

void NetSession::ProcessInput()
{
	ConsumeFrames(mIn, [this](int theType, Reader& theReader)
	{
		HandleMessage(static_cast<ServerMsg>(theType), theReader);
		return mState != State::Failed;
	});
	if (mReconnecting && mResumeTarget && mReceivedTurns >= *mResumeTarget)
	{
		mResumeTarget.reset();
		mReconnecting = false;
		mLostCommands = true;
		mRetryDelay = INITIAL_RETRY_DELAY;
	}
}

void NetSession::HandleMessage(ServerMsg theType, Reader& theReader)
{
	switch (theType)
	{
	case ServerMsg::Welcome:
	{
		const auto aCode = theReader.Str();
		const int anId = theReader.U8();
		const int aStage = theReader.U8();
		const int aMaxPlayers = theReader.U8();
		const uint32_t aToken = theReader.U32();
		if (!theReader.mOk || (mReconnecting && (aCode != mCode || anId != mPlayerId || aStage != mStage || aToken != mToken)))
		{
			Fail("原房间或玩家位置已变更，无法续玩", false);
			break;
		}
		if (mReconnecting)
			break;	// the turns follow
		mCode = aCode;
		mPlayerId = anId;
		mStage = std::clamp(aStage, 1, 5);
		mMaxPlayers = aMaxPlayers;
		mToken = aToken;
		mState = State::Lobby;
		break;
	}

	case ServerMsg::Error:
		switch (static_cast<ErrorCode>(theReader.U8()))
		{
		case ErrorCode::Version:	Fail("游戏版本不同，不能一起玩", false); break;
		case ErrorCode::NoRoom:		Fail("没有这个房间", false); break;
		case ErrorCode::RoomFull:	Fail("房间人数已满", false); break;
		case ErrorCode::CannotResume: Fail("原对局已失效，无法续玩", false); break;
		default:					Fail("主机不接受这个要求", false); break;
		}
		break;

	case ServerMsg::Players:
	{
		mHostId = theReader.U8();
		std::map<int, PlayerInfo> aPlayers;
		for (int i = theReader.U8(); i > 0 && theReader.mOk; i--)
		{
			const int anId = theReader.U8();
			PlayerInfo anInfo = mPlayers.contains(anId) ? mPlayers[anId] : PlayerInfo();
			anInfo.mConnected = theReader.U8() != 0;
			anInfo.mName = theReader.Str();
			aPlayers[anId] = anInfo;
		}
		mPlayers = std::move(aPlayers);
		if (mPlayers.contains(mPlayerId))
			mName = mPlayers[mPlayerId].mName;	// the relay makes names unique; a reconnection must use that one
		break;
	}

	case ServerMsg::Started:
	{
		const uint32_t aSeed = theReader.U32();
		const uint32_t aTotal = theReader.U32();
		const uint32_t aFirst = theReader.mPos < theReader.mSize ? theReader.U32() : 0;
		if (!theReader.mOk || aFirst > mReceivedTurns || aTotal < mReceivedTurns ||
			(mReconnecting ? aSeed != mSeed : mState != State::Lobby))
		{
			Fail("对局进度不匹配，无法续玩", false);
			break;
		}
		if (mReconnecting)
		{
			mResumeTarget = aTotal;
			break;
		}
		mSeed = aSeed;
		mReplayTurns = aTotal;
		mReceivedTurns = 0;
		mTurns.clear();
		mTurn = 0;
		mTickInTurn = 0;
		mState = State::Playing;
		break;
	}

	case ServerMsg::Turn:
	{
		const uint32_t aTurn = theReader.U32();
		if (!theReader.mOk || aTurn > mReceivedTurns || mState != State::Playing || (mReconnecting && !mResumeTarget))
		{
			Fail("回合记录不连续，无法续玩", false);
			break;
		}
		if (aTurn < mReceivedTurns)
			break; // older v2 relays resend the prefix; do not decode its commands
		std::vector<TurnCommand> aCommands;
		for (int i = theReader.U8(); i > 0 && theReader.mOk; i--)
		{
			const int aPlayer = theReader.U8();
			const size_t aSize = static_cast<size_t>(theReader.U8());
			if (const uint8_t* aData = theReader.Bytes(aSize))
				aCommands.push_back({ aPlayer, std::vector<uint8_t>(aData, aData + aSize) });
		}
		if (!theReader.mOk)
		{
			Fail("回合数据不完整", false);
			break;
		}
		mReceivedTurns++;
		if (!aCommands.empty())
			mTurns.emplace_back(aTurn, std::move(aCommands));
		break;
	}

	case ServerMsg::EmptyTurns:
	{
		const uint32_t aFirst = theReader.U32();
		const uint32_t aCount = theReader.U32();
		const uint32_t anEnd = aFirst + aCount;
		if (!theReader.mOk || mState != State::Playing || (mReconnecting && !mResumeTarget) ||
			aFirst > mReceivedTurns || anEnd < aFirst || anEnd > mResumeTarget.value_or(mReplayTurns))
		{
			Fail("空回合记录不连续，无法续玩", false);
			break;
		}
		mReceivedTurns = std::max(mReceivedTurns, anEnd);
		break;
	}

	case ServerMsg::Paused:
		mPauseReason = static_cast<PauseReason>(theReader.U8());
		mPausePlayer = theReader.U8();
		break;

	case ServerMsg::Desync:
		mDesyncTurn = theReader.U32();
		break;

	case ServerMsg::Cursor:
	{
		const auto anItr = mPlayers.find(theReader.U8());
		if (anItr != mPlayers.end())
		{
			anItr->second.mCursorX = theReader.I16();
			anItr->second.mCursorY = theReader.I16();
			anItr->second.mCursorSeed = theReader.U8();
			anItr->second.mHasCursor = true;
		}
		break;
	}

	case ServerMsg::Pong:
		break;
	}
}

void NetSession::SendStart() { if (mState == State::Lobby) AppendFrame(mOut, ClientMsg::Start, {}); }
void NetSession::SendCommand(const Writer& theCommand) { if (mState == State::Playing && !mReconnecting) AppendFrame(mOut, ClientMsg::Command, theCommand.mData); }
void NetSession::SendPause(bool thePause) { if (mState == State::Playing && !mReconnecting) AppendFrame(mOut, ClientMsg::Pause, Writer().U8(thePause).mData); }
void NetSession::SendCursor(int theX, int theY, int theSeed) { if (CanPlay()) AppendFrame(mOut, ClientMsg::Cursor, Writer().U16(theX).U16(theY).U8(theSeed).mData); }
void NetSession::SendHash(uint32_t theTurn, uint32_t theHash) { if (mState == State::Playing && !mReconnecting) AppendFrame(mOut, ClientMsg::Hash, Writer().U32(theTurn).U32(theHash).mData); }

int NetSession::BufferedTicks() const
{
	return static_cast<int>(std::min(mReceivedTurns - mTurn, 100000000U)) * TICKS_PER_TURN - mTickInTurn;
}

int NetSession::TicksToRun()
{
	if (mState != State::Playing || mReconnecting)
		return 0;
	const int aBuffered = BufferedTicks();
	if (aBuffered <= 0)
		mBuffering = true;
	if (mBuffering && aBuffered < JITTER_TURNS * TICKS_PER_TURN && (aBuffered <= 0 || mPauseReason == PauseReason::Running))
		return 0;
	mBuffering = false;
	if (IsCatchingUp())
		return std::min(aBuffered, 200);

	// The buffer only has to outlast the jitter of the connection. What was left even at the worst moment of the last
	// seconds is delay for nothing, so catch up on it unnoticeably.
	constexpr int OBSERVE_FRAMES = 400;
	constexpr int RESERVE_TICKS = 2;
	constexpr int CATCH_UP_INTERVAL = 4;
	mLowestBuffer = std::min(mLowestBuffer, aBuffered);
	if (++mObservedFrames >= OBSERVE_FRAMES)
	{
		mSurplusTicks = std::max(mLowestBuffer - RESERVE_TICKS, 0);
		mLowestBuffer = aBuffered;
		mObservedFrames = 0;
	}
	if (mSurplusTicks > 0 && aBuffered > 2 && mObservedFrames % CATCH_UP_INTERVAL == 0)
	{
		mSurplusTicks--;
		mLowestBuffer--;
		return 2;
	}
	return aBuffered > 3 * TICKS_PER_TURN ? 2 : 1;
}

bool NetSession::BeginTick(std::vector<TurnCommand>& theCommands)
{
	const bool aOpensTurn = mTickInTurn == 0;
	if (aOpensTurn)
	{
		theCommands.clear();
		if (!mTurns.empty() && mTurns.front().first == mTurn)
		{
			theCommands = std::move(mTurns.front().second);
			mTurns.pop_front();
		}
	}
	if (++mTickInTurn == TICKS_PER_TURN)
	{
		mTickInTurn = 0;
		mTurn++;
	}
	return aOpensTurn;
}
