"""
MemberGir - ربات تلگرام عضوگیری و کسب سکه
نسخه‌ی تک‌فایل (همه‌ی ماژول‌ها با هم ادغام شده‌اند تا آپلود روی گیت‌هاب راحت‌تر باشد).
اجرا:
    python bot.py
"""
from __future__ import annotations

import asyncio
import enum
import logging
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple, Union

from dotenv import load_dotenv

from aiogram import F, Router, Bot, Dispatcher, BaseMiddleware
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ChatMemberStatus, ChatType, ParseMode
from aiogram.filters import CommandObject, CommandStart, Filter, StateFilter
from aiogram.filters.callback_data import CallbackData
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    ChatMemberUpdated,
    InlineKeyboardMarkup,
    Message,
    MessageOriginChannel,
    ReplyKeyboardMarkup,
    TelegramObject,
    User as TgUser,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder, ReplyKeyboardBuilder

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    Enum,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
    func,
    select,
)
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


# =====================================================================
# تنظیمات (config.py)
# =====================================================================
def _parse_admin_ids(raw: str) -> set[int]:
    ids: set[int] = set()
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        if not part.lstrip("-").isdigit():
            raise RuntimeError(
                f"مقدار ADMIN_IDS نامعتبر است: '{part}' یک آیدی عددی نیست."
            )
        ids.add(int(part))
    return ids


@dataclass(frozen=True)
class Config:
    bot_token: str
    database_url: str
    admin_ids: set[int]
    sql_echo: bool
    referral_bonus: int
    ads_channel_id: Optional[Union[int, str]]


def load_config() -> Config:
    bot_token = os.getenv("BOT_TOKEN", "").strip()
    if not bot_token:
        raise RuntimeError(
            "BOT_TOKEN تنظیم نشده است. آن را در فایل .env قرار دهید "
            "(نمونه در .env.example موجود است)."
        )

    database_url = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///membergir.db").strip()

    admin_ids = _parse_admin_ids(os.getenv("ADMIN_IDS", ""))

    sql_echo = os.getenv("SQL_ECHO", "false").strip().lower() == "true"

    referral_bonus_raw = os.getenv("REFERRAL_BONUS", "10").strip()
    try:
        referral_bonus = int(referral_bonus_raw)
    except ValueError as exc:
        raise RuntimeError("مقدار REFERRAL_BONUS باید یک عدد صحیح باشد.") from exc

    ads_channel_raw = os.getenv("ADS_CHANNEL_ID", "").strip()
    ads_channel_id: Optional[Union[int, str]] = None
    if ads_channel_raw:
        if ads_channel_raw.lstrip("-").isdigit():
            ads_channel_id = int(ads_channel_raw)
        else:
            ads_channel_id = ads_channel_raw  # مثل @mychannel

    return Config(
        bot_token=bot_token,
        database_url=database_url,
        admin_ids=admin_ids,
        sql_echo=sql_echo,
        referral_bonus=referral_bonus,
        ads_channel_id=ads_channel_id,
    )


config = load_config()


# =====================================================================
# دیتابیس (database.py)
# =====================================================================
class Base(DeclarativeBase):
    """کلاس پایه برای تمام مدل‌های ORM."""
    pass


engine = create_async_engine(
    config.database_url,
    echo=config.sql_echo,
    future=True,
)

async_session_maker = async_sessionmaker(
    bind=engine,
    expire_on_commit=False,
    class_=AsyncSession,
)


async def init_db() -> None:
    """جداول دیتابیس را در صورت نبود می‌سازد."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def close_db() -> None:
    await engine.dispose()


# =====================================================================
# مدل‌ها (models/*.py)
# =====================================================================
class TransactionType(str, enum.Enum):
    EARN_CHANNEL_JOIN = "earn_channel_join"
    REFERRAL_BONUS = "referral_bonus"
    CHANNEL_ESCROW = "channel_escrow"
    CHANNEL_REFUND = "channel_refund"
    ADMIN_ADJUST = "admin_adjust"
    LEAVE_PENALTY = "leave_penalty"


class User(Base):
    __tablename__ = "users"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=False)
    username: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)
    full_name: Mapped[str] = mapped_column(String(255), nullable=False)
    coins: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    is_banned: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    referred_by: Mapped[Optional[int]] = mapped_column(
        BigInteger, ForeignKey("users.id"), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )

    channels: Mapped[List["Channel"]] = relationship(
        back_populates="owner", foreign_keys="Channel.owner_id"
    )
    memberships: Mapped[List["Membership"]] = relationship(back_populates="user")
    transactions: Mapped[List["Transaction"]] = relationship(back_populates="user")

    def __repr__(self) -> str:  # pragma: no cover
        return f"<User id={self.id} coins={self.coins}>"


class Channel(Base):
    __tablename__ = "channels"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    owner_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("users.id"), nullable=False)

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False, unique=True)
    username: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    invite_link: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)
    title: Mapped[str] = mapped_column(String(255), nullable=False)

    required_members: Mapped[int] = mapped_column(Integer, nullable=False)
    reward_per_member: Mapped[int] = mapped_column(Integer, nullable=False)
    current_members: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )

    owner: Mapped["User"] = relationship(back_populates="channels", foreign_keys=[owner_id])
    memberships: Mapped[List["Membership"]] = relationship(
        back_populates="channel", cascade="all, delete-orphan"
    )

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Channel id={self.id} title={self.title!r}>"


class Membership(Base):
    __tablename__ = "memberships"
    __table_args__ = (UniqueConstraint("user_id", "channel_id", name="uq_user_channel"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("users.id"), nullable=False)
    channel_id: Mapped[int] = mapped_column(Integer, ForeignKey("channels.id"), nullable=False)

    rewarded: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    reward_amount: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    revoked: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    joined_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )

    user: Mapped["User"] = relationship(back_populates="memberships")
    channel: Mapped["Channel"] = relationship(back_populates="memberships")

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Membership user={self.user_id} channel={self.channel_id} rewarded={self.rewarded}>"


class Transaction(Base):
    __tablename__ = "transactions"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    user_id: Mapped[int] = mapped_column(BigInteger, ForeignKey("users.id"), nullable=False)
    amount: Mapped[int] = mapped_column(Integer, nullable=False)
    type: Mapped[TransactionType] = mapped_column(Enum(TransactionType), nullable=False)
    description: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    balance_after: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, nullable=False
    )

    user: Mapped["User"] = relationship(back_populates="transactions")

    def __repr__(self) -> str:  # pragma: no cover
        return f"<Transaction user={self.user_id} amount={self.amount} type={self.type}>"


# =====================================================================
# ثابت‌ها (constants.py)
# =====================================================================
class BTN:
    EARN = "🎯 کسب سکه"
    REGISTER_CHANNEL = "📢 ثبت کانال"
    STATS = "📊 آمار من"
    INVITE = "👥 دعوت دوستان"
    HELP = "📖 راهنما"
    ADMIN_PANEL = "🛠 پنل ادمین"
    CANCEL = "❌ انصراف"
    CONFIRM = "✅ تایید"


# پاداش هر عضویت برای همه‌ی کانال‌ها ثابت است و دیگر توسط صاحب کانال قابل تنظیم نیست.
FIXED_REWARD_PER_MEMBER = 2

# کانال اجباری: هرکس بخواهد از ربات استفاده کند، اول باید عضو این کانال شود.
# توجه: ربات باید ادمین همین کانال باشد، وگرنه نمی‌تواند عضویت را چک کند و همه
# را (اشتباهاً) بلاک می‌کند.
MANDATORY_CHANNEL = "@newspersiann"
MANDATORY_CHANNEL_LINK = "https://t.me/newspersiann"


# =====================================================================
# CallbackData ها (callbacks.py)
# =====================================================================
class EarnCallback(CallbackData, prefix="earn"):
    action: str  # "check" | "skip"
    channel_id: int


class AdminMenuCallback(CallbackData, prefix="adm_menu"):
    section: str  # "users" | "channels" | "stats" | "transactions"


class AdminUserCallback(CallbackData, prefix="adm_usr"):
    action: str  # "ban" | "unban"
    user_id: int


class AdminChannelCallback(CallbackData, prefix="adm_ch"):
    action: str  # "activate" | "deactivate" | "delete"
    channel_id: int


# =====================================================================
# حالت‌های FSM (states.py)
# =====================================================================
class ChannelRegisterStates(StatesGroup):
    waiting_for_channel = State()
    waiting_for_required_members = State()
    waiting_for_reward = State()
    waiting_for_confirm = State()


class GrantCoinsStates(StatesGroup):
    waiting_for_input = State()


# =====================================================================
# فیلترها (filters.py)
# =====================================================================
class IsAdmin(Filter):
    """فقط کاربرانی که آیدی‌شان در ADMIN_IDS فایل .env است عبور می‌دهد."""

    async def __call__(self, event: Union[Message, CallbackQuery]) -> bool:
        user = event.from_user
        if user is None:
            return False
        return user.id in config.admin_ids


# =====================================================================
# سرویس‌ها: coin_service.py
# =====================================================================
class InsufficientBalanceError(Exception):
    """وقتی کسر مبلغ باعث منفی شدن موجودی کاربر شود."""


async def change_balance(
    session: AsyncSession,
    user: "User",
    amount: int,
    tx_type: TransactionType,
    description: str = "",
) -> "Transaction":
    """تنها راه مجاز برای تغییر موجودی کاربران در کل پروژه."""
    new_balance = user.coins + amount
    if new_balance < 0:
        raise InsufficientBalanceError(
            f"موجودی کافی نیست. موجودی فعلی: {user.coins}، مبلغ موردنیاز: {abs(amount)}."
        )

    user.coins = new_balance
    session.add(user)

    tx = Transaction(
        user_id=user.id,
        amount=amount,
        type=tx_type,
        description=description,
        balance_after=new_balance,
    )
    session.add(tx)

    await session.commit()
    await session.refresh(user)
    return tx


# قفل‌های موجودی: از رخدادهای همزمان (مثل دوبار پشت‌سرهم زدن دکمه‌ی تایید) روی
# موجودی یک کاربر جلوگیری می‌کند تا هیچ عملیاتی نتواند با موجودی ناکافی انجام شود.
_balance_locks: Dict[int, asyncio.Lock] = {}


def _get_balance_lock(user_id: int) -> asyncio.Lock:
    lock = _balance_locks.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        _balance_locks[user_id] = lock
    return lock


# =====================================================================
# سرویس‌ها: user_service.py
# =====================================================================
async def get_user(session: AsyncSession, user_id: int) -> Optional[User]:
    result = await session.execute(select(User).where(User.id == user_id))
    return result.scalar_one_or_none()


async def get_or_create_user(
    session: AsyncSession,
    tg_user: TgUser,
    referred_by: Optional[int] = None,
) -> Tuple[User, bool]:
    user = await get_user(session, tg_user.id)
    if user is not None:
        changed = False
        if user.username != tg_user.username:
            user.username = tg_user.username
            changed = True
        if user.full_name != tg_user.full_name:
            user.full_name = tg_user.full_name
            changed = True
        if changed:
            await session.commit()
        return user, False

    safe_referrer = referred_by if referred_by and referred_by != tg_user.id else None
    user = User(
        id=tg_user.id,
        username=tg_user.username,
        full_name=tg_user.full_name or str(tg_user.id),
        coins=0,
        is_banned=False,
        referred_by=safe_referrer,
    )
    session.add(user)
    await session.commit()
    await session.refresh(user)
    return user, True


# =====================================================================
# سرویس‌ها: channel_service.py
# =====================================================================
class ChannelServiceError(Exception):
    """خطای منطقی مربوط به ثبت/مدیریت کانال."""


async def create_channel(
    session: AsyncSession,
    owner: User,
    chat_id: int,
    username: Optional[str],
    invite_link: Optional[str],
    title: str,
    required_members: int,
) -> Channel:
    if required_members <= 0:
        raise ChannelServiceError("تعداد عضو موردنیاز باید عددی مثبت باشد.")

    existing = await session.execute(select(Channel).where(Channel.chat_id == chat_id))
    if existing.scalar_one_or_none() is not None:
        raise ChannelServiceError("این کانال قبلاً ثبت شده است.")

    reward_per_member = FIXED_REWARD_PER_MEMBER
    total_cost = required_members * reward_per_member

    # قفل به‌ازای هر کاربر: اگر همین کاربر دوبار پشت‌سرهم (مثلاً با دوبار زدن دکمه‌ی
    # تایید) درخواست ثبت کانال بفرستد، این دو درخواست دیگر همزمان اجرا نمی‌شوند و
    # موجودی درست قبل از کسر شدن، دوباره و به‌صورت تازه از دیتابیس خوانده می‌شود.
    # همین چیزی بود که باعث می‌شد گاهی کانال با وجود موجودی ناکافی ثبت شود.
    async with _get_balance_lock(owner.id):
        fresh_owner = await get_user(session, owner.id)
        current_coins = fresh_owner.coins if fresh_owner is not None else 0
        if fresh_owner is None or current_coins < total_cost:
            raise InsufficientBalanceError(
                f"موجودی شما کافی نیست. برای این کمپین به {total_cost} سکه نیاز است "
                f"و شما {current_coins} سکه دارید."
            )

        channel = Channel(
            owner_id=owner.id,
            chat_id=chat_id,
            username=username,
            invite_link=invite_link,
            title=title,
            required_members=required_members,
            reward_per_member=reward_per_member,
            current_members=0,
            is_active=True,
        )
        session.add(channel)
        await session.flush()

        await change_balance(
            session,
            fresh_owner,
            -total_cost,
            TransactionType.CHANNEL_ESCROW,
            description=f"واریز امانی برای کمپین کانال «{title}» (#{channel.id})",
        )
    return channel


async def get_channel(session: AsyncSession, channel_id: int) -> Optional[Channel]:
    result = await session.execute(select(Channel).where(Channel.id == channel_id))
    return result.scalar_one_or_none()


async def get_active_channel_for_user(
    session: AsyncSession,
    user_id: int,
    exclude_ids: Optional[List[int]] = None,
) -> Optional[Channel]:
    already_rewarded_subq = (
        select(Membership.channel_id)
        .where(Membership.user_id == user_id, Membership.rewarded.is_(True))
        .scalar_subquery()
    )

    query = (
        select(Channel)
        .where(Channel.is_active.is_(True))
        .where(Channel.owner_id != user_id)
        .where(Channel.id.not_in(already_rewarded_subq))
    )
    if exclude_ids:
        query = query.where(Channel.id.not_in(exclude_ids))

    query = query.order_by(Channel.created_at.asc()).limit(1)
    result = await session.execute(query)
    return result.scalar_one_or_none()


async def deactivate_channel(session: AsyncSession, channel: Channel, refund: bool = True) -> None:
    channel.is_active = False
    session.add(channel)

    if refund:
        remaining_slots = max(channel.required_members - channel.current_members, 0)
        remaining_amount = remaining_slots * channel.reward_per_member
        if remaining_amount > 0:
            owner_result = await session.execute(select(User).where(User.id == channel.owner_id))
            owner = owner_result.scalar_one_or_none()
            if owner is not None:
                await change_balance(
                    session,
                    owner,
                    remaining_amount,
                    TransactionType.CHANNEL_REFUND,
                    description=f"بازگشت باقیمانده‌ی امانی کمپین «{channel.title}» (#{channel.id})",
                )
                return

    await session.commit()


async def activate_channel(session: AsyncSession, channel: Channel) -> None:
    channel.is_active = True
    session.add(channel)
    await session.commit()


async def list_channels(
    session: AsyncSession,
    active_only: bool = False,
    limit: int = 20,
    offset: int = 0,
) -> List[Channel]:
    query = select(Channel).order_by(Channel.created_at.desc())
    if active_only:
        query = query.where(Channel.is_active.is_(True))
    query = query.limit(limit).offset(offset)
    result = await session.execute(query)
    return list(result.scalars().all())


async def count_channels(session: AsyncSession) -> int:
    result = await session.execute(select(func.count()).select_from(Channel))
    return result.scalar_one()


# =====================================================================
# سرویس‌ها: membership_service.py
# =====================================================================
_VALID_MEMBER_STATUSES = {
    ChatMemberStatus.MEMBER,
    ChatMemberStatus.ADMINISTRATOR,
    ChatMemberStatus.CREATOR,
}


class AlreadyRewardedError(Exception):
    """کاربر قبلاً برای این کانال پاداش گرفته است."""


class CampaignInactiveError(Exception):
    """کمپین این کانال دیگر فعال نیست."""


class OwnChannelError(Exception):
    """صاحب کانال نمی‌تواند برای عضویت در کانال خودش سکه بگیرد."""


async def is_user_member_of_channel(bot: Bot, chat_id: Union[int, str], user_id: int) -> bool:
    try:
        member = await bot.get_chat_member(chat_id=chat_id, user_id=user_id)
    except Exception as exc:  # noqa: BLE001
        logger.info("get_chat_member failed for chat_id=%s user_id=%s: %s", chat_id, user_id, exc)
        return False
    return member.status in _VALID_MEMBER_STATUSES


async def get_membership(
    session: AsyncSession, user_id: int, channel_id: int
) -> Optional[Membership]:
    result = await session.execute(
        select(Membership).where(
            Membership.user_id == user_id, Membership.channel_id == channel_id
        )
    )
    return result.scalar_one_or_none()


async def reward_membership(session: AsyncSession, user: User, channel: Channel) -> Membership:
    # صاحب کانال نباید بابت عضویت در کانال خودش سکه بگیرد. این چک اینجا انجام می‌شود
    # (نه فقط در لیست کانال‌های قابل عضویت) چون مسیر لینک تبلیغاتی می‌توانست این
    # محدودیت را دور بزند.
    if channel.owner_id == user.id:
        raise OwnChannelError("شما نمی‌توانید برای عضویت در کانال خودتان سکه بگیرید.")

    existing = await get_membership(session, user.id, channel.id)
    if existing is not None and existing.rewarded:
        raise AlreadyRewardedError("شما قبلاً برای این کانال پاداش گرفته‌اید.")

    if not channel.is_active:
        raise CampaignInactiveError("این کمپین دیگر فعال نیست.")

    async with _get_balance_lock(user.id):
        membership = existing or Membership(user_id=user.id, channel_id=channel.id)
        membership.rewarded = True
        membership.revoked = False
        membership.reward_amount = channel.reward_per_member
        session.add(membership)

        channel.current_members += 1
        if channel.current_members >= channel.required_members:
            channel.is_active = False
        session.add(channel)

        try:
            await session.flush()
        except IntegrityError:
            await session.rollback()
            raise AlreadyRewardedError("شما قبلاً برای این کانال پاداش گرفته‌اید.")

        await change_balance(
            session,
            user,
            channel.reward_per_member,
            TransactionType.EARN_CHANNEL_JOIN,
            description=f"پاداش عضویت در کانال «{channel.title}» (#{channel.id})",
        )
    return membership


async def revoke_membership_reward(session: AsyncSession, membership: "Membership", channel: "Channel") -> int:
    """
    وقتی کاربری که قبلاً بابت عضویت در یک کانال پاداش گرفته از آن کانال خارج شود،
    همان مقدار سکه (یا هرچقدر که از موجودی فعلی‌اش باقی مانده) از او کسر می‌شود.
    مقدار واقعاً کسرشده را برمی‌گرداند.
    """
    user = await get_user(session, membership.user_id)
    if user is None:
        return 0

    async with _get_balance_lock(user.id):
        penalty = min(user.coins, membership.reward_amount)
        membership.revoked = True
        session.add(membership)

        if penalty > 0:
            await change_balance(
                session,
                user,
                -penalty,
                TransactionType.LEAVE_PENALTY,
                description=f"کسر سکه به‌دلیل خروج از کانال «{channel.title}» (#{channel.id})",
            )
        else:
            await session.commit()
    return penalty


# =====================================================================
# سرویس‌ها: admin_service.py
# =====================================================================
async def get_stats(session: AsyncSession) -> dict:
    total_users = (await session.execute(select(func.count()).select_from(User))).scalar_one()
    total_banned = (
        await session.execute(
            select(func.count()).select_from(User).where(User.is_banned.is_(True))
        )
    ).scalar_one()
    total_channels = (
        await session.execute(select(func.count()).select_from(Channel))
    ).scalar_one()
    active_channels = (
        await session.execute(
            select(func.count()).select_from(Channel).where(Channel.is_active.is_(True))
        )
    ).scalar_one()
    total_coins = (
        await session.execute(select(func.coalesce(func.sum(User.coins), 0)))
    ).scalar_one()
    total_transactions = (
        await session.execute(select(func.count()).select_from(Transaction))
    ).scalar_one()

    return {
        "total_users": total_users,
        "total_banned": total_banned,
        "total_channels": total_channels,
        "active_channels": active_channels,
        "total_coins": total_coins,
        "total_transactions": total_transactions,
    }


async def ban_user(session: AsyncSession, user: User) -> None:
    user.is_banned = True
    session.add(user)
    await session.commit()


async def unban_user(session: AsyncSession, user: User) -> None:
    user.is_banned = False
    session.add(user)
    await session.commit()


async def list_users(session: AsyncSession, limit: int = 10, offset: int = 0) -> List[User]:
    result = await session.execute(
        select(User).order_by(User.created_at.desc()).limit(limit).offset(offset)
    )
    return list(result.scalars().all())


async def list_recent_transactions(session: AsyncSession, limit: int = 15) -> List[Transaction]:
    result = await session.execute(
        select(Transaction).order_by(Transaction.created_at.desc()).limit(limit)
    )
    return list(result.scalars().all())


# =====================================================================
# کیبوردها: keyboards/main_menu.py
# =====================================================================
def main_menu_keyboard(is_admin: bool = False) -> ReplyKeyboardMarkup:
    builder = ReplyKeyboardBuilder()
    builder.button(text=BTN.EARN)
    builder.button(text=BTN.REGISTER_CHANNEL)
    builder.button(text=BTN.STATS)
    builder.button(text=BTN.INVITE)
    builder.button(text=BTN.HELP)

    sizes = [2, 2, 1]
    if is_admin:
        builder.button(text=BTN.ADMIN_PANEL)
        sizes.append(1)

    builder.adjust(*sizes)
    return builder.as_markup(resize_keyboard=True)


# =====================================================================
# کیبوردها: keyboards/channel.py
# =====================================================================
def cancel_keyboard() -> ReplyKeyboardMarkup:
    builder = ReplyKeyboardBuilder()
    builder.button(text=BTN.CANCEL)
    return builder.as_markup(resize_keyboard=True)


# =====================================================================
# کیبوردها: keyboards/earn.py
# =====================================================================
def _channel_link(channel: Channel) -> str | None:
    if channel.invite_link:
        return channel.invite_link
    if channel.username:
        return f"https://t.me/{channel.username.lstrip('@')}"
    return None


def earn_channel_keyboard(channel: Channel) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    link = _channel_link(channel)
    if link:
        builder.button(text="➕ عضویت در کانال", url=link)
    builder.button(
        text="✅ بررسی عضویت",
        callback_data=EarnCallback(action="check", channel_id=channel.id).pack(),
    )
    builder.button(
        text="⏭ کانال بعدی",
        callback_data=EarnCallback(action="skip", channel_id=channel.id).pack(),
    )
    builder.adjust(1)
    return builder.as_markup()


# =====================================================================
# کیبوردها: keyboards/admin.py
# =====================================================================
def admin_panel_keyboard() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.button(text="👤 کاربران", callback_data=AdminMenuCallback(section="users").pack())
    builder.button(text="📢 کانال‌ها", callback_data=AdminMenuCallback(section="channels").pack())
    builder.button(text="📈 آمار کلی", callback_data=AdminMenuCallback(section="stats").pack())
    builder.button(
        text="💳 تراکنش‌ها", callback_data=AdminMenuCallback(section="transactions").pack()
    )
    builder.button(
        text="💰 افزودن سکه به کاربر", callback_data=AdminMenuCallback(section="grant_coins").pack()
    )
    builder.adjust(2, 2, 1)
    return builder.as_markup()


def admin_channel_row_keyboard(channel_id: int, is_active: bool) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    if is_active:
        builder.button(
            text="⏸ غیرفعال کردن",
            callback_data=AdminChannelCallback(action="deactivate", channel_id=channel_id).pack(),
        )
    else:
        builder.button(
            text="▶️ فعال کردن",
            callback_data=AdminChannelCallback(action="activate", channel_id=channel_id).pack(),
        )
    builder.adjust(1)
    return builder.as_markup()


def admin_user_row_keyboard(user_id: int, is_banned: bool) -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    if is_banned:
        builder.button(
            text="✅ رفع مسدودی",
            callback_data=AdminUserCallback(action="unban", user_id=user_id).pack(),
        )
    else:
        builder.button(
            text="🚫 مسدود کردن",
            callback_data=AdminUserCallback(action="ban", user_id=user_id).pack(),
        )
    builder.adjust(1)
    return builder.as_markup()


# =====================================================================
# کیبوردها: keyboards/mandatory_join.py
# =====================================================================
MANDATORY_JOIN_CHECK_CALLBACK = "mandatory_join_check"

MANDATORY_JOIN_TEXT = (
    "🚫 <b>برای استفاده از ربات باید اول عضو کانال زیر بشی:</b>\n\n"
    f"📢 {MANDATORY_CHANNEL_LINK}\n\n"
    "بعد از عضویت، روی دکمه‌ی «عضو شدم، بررسی کن» بزن."
)


def mandatory_join_keyboard() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.button(text="➕ عضویت در کانال", url=MANDATORY_CHANNEL_LINK)
    builder.button(text="✅ عضو شدم، بررسی کن", callback_data=MANDATORY_JOIN_CHECK_CALLBACK)
    builder.adjust(1)
    return builder.as_markup()


# =====================================================================
# میان‌افزارها: middlewares/db.py
# =====================================================================
class DbSessionMiddleware(BaseMiddleware):
    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: Dict[str, Any],
    ) -> Any:
        async with async_session_maker() as session:
            data["session"] = session
            return await handler(event, data)


# =====================================================================
# میان‌افزارها: middlewares/ban_check.py
# =====================================================================
BAN_TEXT = "⛔️ حساب شما توسط ادمین مسدود شده است و امکان استفاده از ربات را ندارید."


class BanCheckMiddleware(BaseMiddleware):
    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: Union[Message, CallbackQuery],
        data: Dict[str, Any],
    ) -> Any:
        session: AsyncSession = data["session"]
        tg_user = event.from_user

        if tg_user is not None:
            user = await get_user(session, tg_user.id)
            if user is not None and user.is_banned:
                if isinstance(event, CallbackQuery):
                    await event.answer(BAN_TEXT, show_alert=True)
                else:
                    await event.answer(BAN_TEXT)
                return None

        return await handler(event, data)


# =====================================================================
# میان‌افزارها: middlewares/mandatory_join.py
# =====================================================================
class MandatoryJoinMiddleware(BaseMiddleware):
    """
    قبل از اجرای هر هندلر دیگری (به‌جز خود دکمه‌ی «بررسی عضویت»)، چک می‌کند که
    کاربر عضو MANDATORY_CHANNEL هست یا نه. اگر نبود، به‌جای هندلر اصلی، پیام
    عضویت اجباری نشانش می‌دهد و اجازه‌ی ادامه نمی‌دهد.
    ادمین‌ها (ADMIN_IDS) از این چک معاف هستند تا هیچ‌وقت خودشان از پنل ادمین قفل نشوند.
    """

    async def __call__(
        self,
        handler: Callable[[TelegramObject, Dict[str, Any]], Awaitable[Any]],
        event: Union[Message, CallbackQuery],
        data: Dict[str, Any],
    ) -> Any:
        tg_user = event.from_user
        if tg_user is None or tg_user.id in config.admin_ids:
            return await handler(event, data)

        # به خود دکمه‌ی «عضو شدم، بررسی کن» اجازه بده تا هندلرش دوباره وضعیت را چک کند
        if isinstance(event, CallbackQuery) and event.data == MANDATORY_JOIN_CHECK_CALLBACK:
            return await handler(event, data)

        bot: Bot = data["bot"]
        is_member = await is_user_member_of_channel(bot, MANDATORY_CHANNEL, tg_user.id)
        if is_member:
            return await handler(event, data)

        if isinstance(event, CallbackQuery):
            await event.answer("لطفاً اول عضو کانال شوید.", show_alert=True)
        else:
            await event.answer(MANDATORY_JOIN_TEXT, reply_markup=mandatory_join_keyboard())
        return None


# =====================================================================
# هندلرها: handlers/start.py
# =====================================================================
start_router = Router(name="start")

WELCOME_TEXT = (
    "👋 سلام {name} عزیز!\n\n"
    "به ربات <b>MemberGir</b> خوش آمدید 🎉\n"
    "با این ربات می‌تونی:\n"
    "🎯 با عضویت در کانال‌ها سکه جمع کنی\n"
    "📢 کانال خودت رو برای عضوگیری ثبت کنی\n"
    "👥 با دعوت دوستات سکه‌ی بیشتری بگیری\n\n"
    "از منوی پایین یکی از گزینه‌ها رو انتخاب کن 👇"
)


def _parse_referrer_id(command: CommandObject) -> Optional[int]:
    if not command.args:
        return None
    args = command.args.strip()
    if args.startswith("ref_"):
        args = args[4:]
        if args.isdigit():
            return int(args)
    return None


def _parse_earn_channel_id(command: CommandObject) -> Optional[int]:
    if not command.args:
        return None
    args = command.args.strip()
    if args.startswith("earn_"):
        args = args[5:]
        if args.isdigit():
            return int(args)
    return None


@start_router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject, session: AsyncSession) -> None:
    referrer_id = _parse_referrer_id(command)
    referrer = None
    if referrer_id is not None and referrer_id != message.from_user.id:
        referrer = await get_user(session, referrer_id)

    user, is_new = await get_or_create_user(
        session,
        message.from_user,
        referred_by=referrer.id if referrer is not None else None,
    )

    if is_new and referrer is not None and not referrer.is_banned:
        await change_balance(
            session,
            referrer,
            config.referral_bonus,
            TransactionType.REFERRAL_BONUS,
            description=f"پاداش دعوت موفق کاربر {user.id}",
        )

    is_admin = user.id in config.admin_ids
    await message.answer(
        WELCOME_TEXT.format(name=message.from_user.full_name),
        reply_markup=main_menu_keyboard(is_admin=is_admin),
    )

    # اگر کاربر از روی لینک تبلیغاتی یک کانال خاص (پست‌شده در کانال ادمین) وارد شده،
    # مستقیم همان کانال را برایش نمایش می‌دهیم تا بلافاصله بتواند عضو شود و سکه بگیرد.
    earn_channel_id = _parse_earn_channel_id(command)
    if earn_channel_id is not None:
        channel = await get_channel(session, earn_channel_id)
        # اگر خود صاحب کانال روی لینک تبلیغاتی کانال خودش بزند، کارت عضویت/پاداش
        # نشانش داده نمی‌شود (قبلاً همین مسیر باعث می‌شد صاحب کانال بابت عضویت در
        # کانال خودش سکه بگیرد).
        if channel is not None and channel.is_active and channel.owner_id != user.id:
            await message.answer(_channel_text(channel), reply_markup=earn_channel_keyboard(channel))


@start_router.callback_query(F.data == MANDATORY_JOIN_CHECK_CALLBACK)
async def mandatory_join_check(callback: CallbackQuery, session: AsyncSession) -> None:
    is_member = await is_user_member_of_channel(
        callback.bot, MANDATORY_CHANNEL, callback.from_user.id
    )
    if not is_member:
        await callback.answer("❌ هنوز عضو کانال نشدی. اول عضو شو، بعد دوباره امتحان کن.", show_alert=True)
        return

    await callback.answer("✅ عضویت تایید شد!", show_alert=True)
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:  # noqa: BLE001
        pass

    user, _ = await get_or_create_user(session, callback.from_user)
    is_admin = user.id in config.admin_ids
    await callback.message.answer(
        WELCOME_TEXT.format(name=callback.from_user.full_name),
        reply_markup=main_menu_keyboard(is_admin=is_admin),
    )


# =====================================================================
# هندلرها: handlers/admin.py
# =====================================================================
admin_router = Router(name="admin")
admin_router.message.filter(IsAdmin())
admin_router.callback_query.filter(IsAdmin())


@admin_router.message(F.text == BTN.ADMIN_PANEL)
async def admin_panel_entry(message: Message) -> None:
    await message.answer("🛠 <b>پنل مدیریت</b>\nیک بخش را انتخاب کن:", reply_markup=admin_panel_keyboard())


@admin_router.callback_query(AdminMenuCallback.filter(F.section == "stats"))
async def admin_stats(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer()
    stats_data = await get_stats(session)
    text = (
        "📈 <b>آمار کلی ربات</b>\n\n"
        f"👤 کل کاربران: {stats_data['total_users']}\n"
        f"🚫 کاربران مسدود: {stats_data['total_banned']}\n"
        f"📢 کل کانال‌ها: {stats_data['total_channels']}\n"
        f"✅ کمپین‌های فعال: {stats_data['active_channels']}\n"
        f"💰 مجموع سکه‌ی در گردش: {stats_data['total_coins']}\n"
        f"💳 کل تراکنش‌ها: {stats_data['total_transactions']}"
    )
    await callback.message.answer(text)


@admin_router.callback_query(AdminMenuCallback.filter(F.section == "users"))
async def admin_users(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer()
    users = await list_users(session, limit=10)
    if not users:
        await callback.message.answer("کاربری ثبت نشده است.")
        return

    await callback.message.answer("👤 <b>۱۰ کاربر اخیر:</b>")
    for u in users:
        status = "🚫 مسدود" if u.is_banned else "✅ فعال"
        text = (
            f"🆔 <code>{u.id}</code>\n"
            f"👤 {u.full_name} (@{u.username or '—'})\n"
            f"💰 موجودی: {u.coins} سکه\n"
            f"وضعیت: {status}"
        )
        await callback.message.answer(text, reply_markup=admin_user_row_keyboard(u.id, u.is_banned))


@admin_router.callback_query(AdminUserCallback.filter())
async def admin_user_action(
    callback: CallbackQuery, callback_data: AdminUserCallback, session: AsyncSession
) -> None:
    user = await get_user(session, callback_data.user_id)
    if user is None:
        await callback.answer("کاربر یافت نشد.", show_alert=True)
        return

    if callback_data.action == "ban":
        await ban_user(session, user)
        await callback.answer("کاربر مسدود شد.")
    elif callback_data.action == "unban":
        await unban_user(session, user)
        await callback.answer("کاربر رفع مسدودی شد.")

    status = "🚫 مسدود" if user.is_banned else "✅ فعال"
    await callback.message.edit_reply_markup(reply_markup=admin_user_row_keyboard(user.id, user.is_banned))
    await callback.message.answer(f"وضعیت کاربر <code>{user.id}</code> به‌روزرسانی شد: {status}")


@admin_router.callback_query(AdminMenuCallback.filter(F.section == "channels"))
async def admin_channels(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer()
    channels = await list_channels(session, limit=10)
    if not channels:
        await callback.message.answer("کانالی ثبت نشده است.")
        return

    await callback.message.answer("📢 <b>۱۰ کانال اخیر:</b>")
    for ch in channels:
        status = "✅ فعال" if ch.is_active else "⏸ غیرفعال"
        text = (
            f"🆔 {ch.id} — {ch.title}\n"
            f"👤 مالک: <code>{ch.owner_id}</code>\n"
            f"👥 پیشرفت: {ch.current_members}/{ch.required_members}\n"
            f"🎁 پاداش هر عضویت: {ch.reward_per_member} سکه\n"
            f"وضعیت: {status}"
        )
        await callback.message.answer(text, reply_markup=admin_channel_row_keyboard(ch.id, ch.is_active))


@admin_router.callback_query(AdminChannelCallback.filter())
async def admin_channel_action(
    callback: CallbackQuery, callback_data: AdminChannelCallback, session: AsyncSession
) -> None:
    channel = await get_channel(session, callback_data.channel_id)
    if channel is None:
        await callback.answer("کانال یافت نشد.", show_alert=True)
        return

    if callback_data.action == "deactivate":
        await deactivate_channel(session, channel, refund=True)
        await callback.answer("کمپین غیرفعال شد و باقیمانده‌ی امانی به مالک بازگشت داده شد.")
    elif callback_data.action == "activate":
        await activate_channel(session, channel)
        await callback.answer("کمپین فعال شد.")

    await callback.message.edit_reply_markup(
        reply_markup=admin_channel_row_keyboard(channel.id, channel.is_active)
    )


@admin_router.callback_query(AdminMenuCallback.filter(F.section == "grant_coins"))
async def admin_grant_coins_start(callback: CallbackQuery, state: FSMContext) -> None:
    await callback.answer()
    await state.set_state(GrantCoinsStates.waiting_for_input)
    await callback.message.answer(
        "💰 آیدی عددی کاربر و تعداد سکه‌ای که می‌خوای بدی رو با یک فاصله بفرست.\n\n"
        "مثال (برای دادن ۵۰۰ سکه به کاربر با آیدی 123456789):\n"
        "<code>123456789 500</code>\n\n"
        "برای گرفتن سکه (کسر کردن)، عدد منفی بفرست، مثلاً:\n"
        "<code>123456789 -50</code>\n\n"
        "اگه می‌خوای به خودت سکه بدی، آیدی عددی خودتو بفرست (همونی که تو ADMIN_IDS گذاشتی)."
    )


@admin_router.message(GrantCoinsStates.waiting_for_input)
async def admin_grant_coins_finish(message: Message, state: FSMContext, session: AsyncSession) -> None:
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[0].lstrip("-").isdigit() or not parts[1].lstrip("-").isdigit():
        await message.answer("❌ فرمت اشتباهه. دوباره بفرست: آیدی عددی و مقدار سکه با یک فاصله (مثلاً: 123456789 500)")
        return

    target_id, amount = int(parts[0]), int(parts[1])
    if amount == 0:
        await message.answer("❌ مقدار سکه نمی‌تواند صفر باشد.")
        return

    user = await get_user(session, target_id)
    if user is None:
        await message.answer(
            "❌ همچین کاربری پیدا نشد. اول باید این آیدی حداقل یک‌بار دستور /start رو به ربات زده باشه."
        )
        await state.clear()
        return

    try:
        await change_balance(
            session, user, amount, TransactionType.ADMIN_ADJUST, description="افزودن دستی توسط ادمین"
        )
    except InsufficientBalanceError as exc:
        await message.answer(f"❌ {exc}")
        await state.clear()
        return

    await state.clear()
    sign = "به" if amount > 0 else "از"
    await message.answer(
        f"✅ انجام شد. {abs(amount)} سکه {sign} موجودی کاربر <code>{target_id}</code> "
        f"{'اضافه' if amount > 0 else 'کم'} شد.\n"
        f"موجودی فعلی: <b>{user.coins}</b> سکه"
    )


@admin_router.callback_query(AdminMenuCallback.filter(F.section == "transactions"))
async def admin_transactions(callback: CallbackQuery, session: AsyncSession) -> None:
    await callback.answer()
    txs = await list_recent_transactions(session, limit=15)
    if not txs:
        await callback.message.answer("تراکنشی ثبت نشده است.")
        return

    lines = ["💳 <b>۱۵ تراکنش اخیر:</b>", ""]
    for tx in txs:
        sign = "+" if tx.amount >= 0 else ""
        lines.append(f"👤 <code>{tx.user_id}</code> | {tx.type.value} | {sign}{tx.amount} | مانده: {tx.balance_after}")
    await callback.message.answer("\n".join(lines))


# =====================================================================
# هندلرها: handlers/channel_register.py
# =====================================================================
channel_register_router = Router(name="channel_register")

_OWNER_STATUSES = {ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR}


async def _back_to_menu(message: Message, session: AsyncSession, text: str) -> None:
    user, _ = await get_or_create_user(session, message.from_user)
    is_admin = user.id in config.admin_ids
    await message.answer(text, reply_markup=main_menu_keyboard(is_admin=is_admin))


@channel_register_router.message(F.text == BTN.CANCEL, StateFilter(ChannelRegisterStates))
async def cancel_registration(message: Message, state: FSMContext, session: AsyncSession) -> None:
    await state.clear()
    await _back_to_menu(message, session, "❌ فرآیند ثبت کانال لغو شد.")


@channel_register_router.message(F.text == BTN.REGISTER_CHANNEL)
async def register_start(message: Message, state: FSMContext) -> None:
    await state.set_state(ChannelRegisterStates.waiting_for_channel)
    await message.answer(
        "📢 <b>ثبت کانال جدید</b>\n\n"
        "1. ربات را به عنوان <b>ادمین</b> کانالت اضافه کن.\n"
        "2. یک پیام از کانالت را همین‌جا <b>فوروارد</b> کن، یا یوزرنیم کانال را مثل @channel بفرست.\n\n"
        "برای انصراف در هر مرحله، دکمه‌ی زیر را بزن.",
        reply_markup=cancel_keyboard(),
    )


@channel_register_router.message(ChannelRegisterStates.waiting_for_channel)
async def register_receive_channel(
    message: Message, state: FSMContext, session: AsyncSession, bot: Bot
) -> None:
    chat_id: Optional[int] = None

    if message.forward_origin is not None and isinstance(message.forward_origin, MessageOriginChannel):
        chat_id = message.forward_origin.chat.id
    elif message.forward_from_chat is not None and message.forward_from_chat.type == ChatType.CHANNEL:
        chat_id = message.forward_from_chat.id
    elif message.text and message.text.strip().startswith("@"):
        try:
            chat = await bot.get_chat(message.text.strip())
            if chat.type == ChatType.CHANNEL:
                chat_id = chat.id
        except Exception:  # noqa: BLE001
            chat_id = None

    if chat_id is None:
        await message.answer(
            "❌ کانال شناسایی نشد. یک پیام از کانال فوروارد کن یا یوزرنیم کانال را مثل @channel بفرست."
        )
        return

    try:
        bot_member = await bot.get_chat_member(chat_id, bot.id)
    except Exception:  # noqa: BLE001
        await message.answer("❌ ربات به این کانال دسترسی ندارد. اول ربات را ادمین کانال کن و دوباره تلاش کن.")
        return

    if bot_member.status != ChatMemberStatus.ADMINISTRATOR:
        await message.answer("❌ ربات باید ادمین کانال باشد. لطفاً ربات را ادمین کن و دوباره تلاش کن.")
        return

    try:
        user_member = await bot.get_chat_member(chat_id, message.from_user.id)
    except Exception:  # noqa: BLE001
        await message.answer("❌ نتوانستم عضویت شما در این کانال را بررسی کنم. دوباره تلاش کن.")
        return

    if user_member.status not in _OWNER_STATUSES:
        await message.answer("❌ فقط ادمین یا مالک کانال می‌تواند آن را ثبت کند.")
        return

    chat = await bot.get_chat(chat_id)
    invite_link = chat.invite_link
    if not invite_link and not chat.username:
        try:
            invite_link = await bot.export_chat_invite_link(chat_id)
        except Exception:  # noqa: BLE001
            invite_link = None

    await state.update_data(
        chat_id=chat_id,
        title=chat.title or "کانال",
        username=chat.username,
        invite_link=invite_link,
    )
    await state.set_state(ChannelRegisterStates.waiting_for_required_members)
    await message.answer("👥 چند عضو جدید برای این کمپین نیاز داری؟ (یک عدد صحیح بفرست، مثلاً 100)")


@channel_register_router.message(ChannelRegisterStates.waiting_for_required_members)
async def register_receive_required(message: Message, state: FSMContext) -> None:
    text = (message.text or "").strip()
    if not text.isdigit() or int(text) <= 0:
        await message.answer("❌ لطفاً یک عدد صحیح مثبت بفرست (مثلاً 100).")
        return

    required_members = int(text)
    reward = FIXED_REWARD_PER_MEMBER  # پاداش هر عضویت دیگر توسط صاحب کانال انتخاب نمی‌شود
    total_cost = required_members * reward

    data = await state.get_data()
    await state.update_data(required_members=required_members, reward_per_member=reward)
    await state.set_state(ChannelRegisterStates.waiting_for_confirm)
    await message.answer(
        "📋 <b>خلاصه‌ی کمپین</b>\n\n"
        f"📢 کانال: {data['title']}\n"
        f"👥 عضو موردنیاز: {required_members}\n"
        f"🎁 پاداش هر عضویت: <b>{reward} سکه</b> (پاداش برای همه‌ی کانال‌ها ثابت است)\n"
        f"💰 هزینه‌ی کل (از موجودی شما کسر می‌شود): <b>{total_cost}</b> سکه\n\n"
        f"برای تایید بنویس «{BTN.CONFIRM}» و برای انصراف دکمه‌ی زیر را بزن."
    )


@channel_register_router.message(ChannelRegisterStates.waiting_for_reward)
async def register_receive_reward(message: Message, state: FSMContext) -> None:
    # این مرحله دیگر در جریان عادی ثبت کانال استفاده نمی‌شود، چون پاداش هر عضویت
    # ثابت است (FIXED_REWARD_PER_MEMBER) و دیگر از کاربر پرسیده نمی‌شود. این هندلر
    # فقط برای سازگاری با ساختار قبلی نگه داشته شده و در عمل هرگز فراخوانی نمی‌شود.
    await state.set_state(ChannelRegisterStates.waiting_for_confirm)
    await message.answer(f"لطفاً برای تایید بنویس «{BTN.CONFIRM}» یا با دکمه‌ی زیر انصراف بده.")


async def _announce_channel_in_ads_channel(bot: Bot, channel: "Channel") -> None:
    """
    اگر ADS_CHANNEL_ID تنظیم شده باشد، برای هر کانال تازه‌ثبت‌شده یک پست تبلیغاتی
    در کانال ادمین ارسال می‌کند. دکمه‌ی «دریافت سکه» کاربر را با یک لینک اختصاصی
    مستقیم به چت خصوصی ربات و همان کمپین می‌فرستد.
    """
    if not config.ads_channel_id:
        return

    try:
        bot_info = await bot.get_me()
        deep_link = f"https://t.me/{bot_info.username}?start=earn_{channel.id}"

        builder = InlineKeyboardBuilder()
        link = _channel_link(channel)
        if link:
            builder.button(text="➕ عضویت در کانال", url=link)
        builder.button(text="💰 دریافت سکه", url=deep_link)
        builder.adjust(1)

        ad_text = (
            "📢 <b>کانال جدید برای عضویت!</b>\n\n"
            f"عنوان: <b>{channel.title}</b>\n"
            f"🎁 پاداش عضویت: <b>{channel.reward_per_member}</b> سکه\n"
            f"👥 ظرفیت: <b>{channel.required_members}</b> نفر\n\n"
            "برای گرفتن سکه، اول عضو کانال بالا شو، بعد روی «دریافت سکه» بزن."
        )

        await bot.send_message(
            chat_id=config.ads_channel_id,
            text=ad_text,
            reply_markup=builder.as_markup(),
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("ارسال پست تبلیغاتی به ADS_CHANNEL_ID ناموفق بود: %s", exc)


@channel_register_router.message(ChannelRegisterStates.waiting_for_confirm, F.text == BTN.CONFIRM)
async def register_confirm(message: Message, state: FSMContext, session: AsyncSession) -> None:
    data = await state.get_data()
    user, _ = await get_or_create_user(session, message.from_user)

    try:
        channel = await create_channel(
            session,
            owner=user,
            chat_id=data["chat_id"],
            username=data.get("username"),
            invite_link=data.get("invite_link"),
            title=data["title"],
            required_members=data["required_members"],
        )
    except (ChannelServiceError, InsufficientBalanceError) as exc:
        await state.clear()
        await _back_to_menu(message, session, f"❌ {exc}")
        return

    await state.clear()
    await _back_to_menu(
        message,
        session,
        f"✅ کانال «{channel.title}» با موفقیت ثبت شد و در صف عضوگیری قرار گرفت!",
    )
    await _announce_channel_in_ads_channel(message.bot, channel)


@channel_register_router.message(ChannelRegisterStates.waiting_for_confirm)
async def register_confirm_invalid(message: Message) -> None:
    await message.answer(f"لطفاً برای تایید بنویس «{BTN.CONFIRM}» یا با دکمه‌ی زیر انصراف بده.")


# =====================================================================
# هندلرها: handlers/earn.py
# =====================================================================
earn_router = Router(name="earn")


def _channel_text(channel: Channel) -> str:
    remaining = max(channel.required_members - channel.current_members, 0)
    return (
        "🎯 <b>کسب سکه</b>\n\n"
        f"📢 کانال: <b>{channel.title}</b>\n"
        f"🎁 پاداش عضویت: <b>{channel.reward_per_member}</b> سکه\n"
        f"👥 ظرفیت باقیمانده: <b>{remaining}</b> نفر\n\n"
        "1️⃣ روی «عضویت در کانال» بزن\n"
        "2️⃣ بعد از عضویت، روی «بررسی عضویت» بزن تا سکه‌ات رو بگیری"
    )


async def _send_next_channel(
    message: Message,
    session: AsyncSession,
    user_id: int,
    exclude_id: Optional[int] = None,
) -> None:
    exclude_ids = [exclude_id] if exclude_id is not None else None
    channel = await get_active_channel_for_user(session, user_id, exclude_ids=exclude_ids)
    if channel is None:
        await message.answer("😔 در حال حاضر کانال فعالی برای عضویت وجود ندارد. بعداً دوباره سر بزن!")
        return
    await message.answer(_channel_text(channel), reply_markup=earn_channel_keyboard(channel))


@earn_router.message(F.text == BTN.EARN)
async def earn_entry(message: Message, session: AsyncSession) -> None:
    user, _ = await get_or_create_user(session, message.from_user)
    await _send_next_channel(message, session, user.id)


@earn_router.callback_query(EarnCallback.filter(F.action == "skip"))
async def earn_skip(
    callback: CallbackQuery, callback_data: EarnCallback, session: AsyncSession
) -> None:
    await callback.answer()
    user, _ = await get_or_create_user(session, callback.from_user)
    await _send_next_channel(callback.message, session, user.id, exclude_id=callback_data.channel_id)


@earn_router.callback_query(EarnCallback.filter(F.action == "check"))
async def earn_check(
    callback: CallbackQuery, callback_data: EarnCallback, session: AsyncSession
) -> None:
    user, _ = await get_or_create_user(session, callback.from_user)
    channel = await get_channel(session, callback_data.channel_id)

    if channel is None:
        await callback.answer("این کانال دیگر وجود ندارد.", show_alert=True)
        return

    existing = await get_membership(session, user.id, channel.id)
    if existing is not None and existing.rewarded:
        await callback.answer("✅ شما قبلاً برای این کانال پاداش گرفته‌اید.", show_alert=True)
        await _send_next_channel(callback.message, session, user.id, exclude_id=channel.id)
        return

    is_member = await is_user_member_of_channel(callback.bot, channel.chat_id, user.id)
    if not is_member:
        await callback.answer("❌ هنوز عضو کانال نشده‌اید! ابتدا عضو شوید و دوباره تلاش کنید.", show_alert=True)
        return

    try:
        await reward_membership(session, user, channel)
    except OwnChannelError:
        await callback.answer("❌ نمی‌توانید برای عضویت در کانال خودتان سکه بگیرید.", show_alert=True)
        await _send_next_channel(callback.message, session, user.id, exclude_id=channel.id)
        return
    except AlreadyRewardedError:
        await callback.answer("✅ شما قبلاً برای این کانال پاداش گرفته‌اید.", show_alert=True)
        return
    except CampaignInactiveError:
        await callback.answer("این کمپین دیگر فعال نیست.", show_alert=True)
        await _send_next_channel(callback.message, session, user.id, exclude_id=channel.id)
        return

    await callback.answer(
        f"🎉 تبریک! {channel.reward_per_member} سکه به موجودی شما اضافه شد.", show_alert=True
    )
    try:
        await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:  # noqa: BLE001
        pass
    await _send_next_channel(callback.message, session, user.id, exclude_id=channel.id)


# =====================================================================
# هندلرها: handlers/channel_events.py (تشخیص خروج از کانال و کسر سکه)
# =====================================================================
channel_events_router = Router(name="channel_events")

_STILL_MEMBER_STATUSES = {
    ChatMemberStatus.MEMBER,
    ChatMemberStatus.ADMINISTRATOR,
    ChatMemberStatus.CREATOR,
}
_LEFT_CHANNEL_STATUSES = {ChatMemberStatus.LEFT, ChatMemberStatus.KICKED}


@channel_events_router.chat_member()
async def handle_channel_member_left(event: ChatMemberUpdated, session: AsyncSession) -> None:
    """
    وقتی کاربری که قبلاً بابت عضویت در یکی از کانال‌های ثبت‌شده پاداش گرفته،
    آن کانال را ترک کند (یا از آن اخراج شود)، پاداشی که گرفته بود از او پس گرفته
    می‌شود. این هندلر فقط برای کانال‌هایی کار می‌کند که ربات در آن‌ها ادمین است.
    """
    old_status = event.old_chat_member.status
    new_status = event.new_chat_member.status
    if old_status not in _STILL_MEMBER_STATUSES or new_status not in _LEFT_CHANNEL_STATUSES:
        return

    result = await session.execute(select(Channel).where(Channel.chat_id == event.chat.id))
    channel = result.scalar_one_or_none()
    if channel is None:
        return

    left_user_id = event.new_chat_member.user.id
    membership = await get_membership(session, left_user_id, channel.id)
    if membership is None or not membership.rewarded or membership.revoked:
        return

    await revoke_membership_reward(session, membership, channel)


# =====================================================================
# هندلرها: handlers/stats.py
# =====================================================================
stats_router = Router(name="stats")

TX_LABELS = {
    "earn_channel_join": "🎯 پاداش عضویت",
    "referral_bonus": "👥 پاداش دعوت",
    "channel_escrow": "📢 واریز امانی کانال",
    "channel_refund": "↩️ بازگشت امانی",
    "admin_adjust": "🛠 تنظیم ادمین",
    "leave_penalty": "⚠️ کسر به‌دلیل خروج از کانال",
}


@stats_router.message(F.text == BTN.STATS)
async def show_stats(message: Message, session: AsyncSession) -> None:
    user, _ = await get_or_create_user(session, message.from_user)

    result = await session.execute(
        select(Transaction)
        .where(Transaction.user_id == user.id)
        .order_by(Transaction.created_at.desc())
        .limit(10)
    )
    transactions = list(result.scalars().all())

    lines = [
        "📊 <b>آمار شما</b>",
        f"💰 موجودی فعلی: <b>{user.coins}</b> سکه",
        "",
        "🧾 آخرین تراکنش‌ها:",
    ]
    if not transactions:
        lines.append("هنوز تراکنشی ثبت نشده است.")
    else:
        for tx in transactions:
            sign = "+" if tx.amount >= 0 else ""
            label = TX_LABELS.get(tx.type.value, tx.type.value)
            lines.append(f"• {label}: {sign}{tx.amount} سکه (موجودی بعد از تراکنش: {tx.balance_after})")

    await message.answer("\n".join(lines))


# =====================================================================
# هندلرها: handlers/referral.py
# =====================================================================
referral_router = Router(name="referral")


@referral_router.message(F.text == BTN.INVITE)
async def invite_friends(message: Message, session: AsyncSession) -> None:
    user, _ = await get_or_create_user(session, message.from_user)
    bot_info = await message.bot.get_me()
    link = f"https://t.me/{bot_info.username}?start=ref_{user.id}"

    invited_count = (
        await session.execute(
            select(func.count()).select_from(User).where(User.referred_by == user.id)
        )
    ).scalar_one()

    text = (
        "👥 <b>دعوت دوستان</b>\n\n"
        f"به ازای هر دعوت موفق <b>{config.referral_bonus}</b> سکه جایزه می‌گیری!\n\n"
        f"🔗 لینک اختصاصی تو:\n{link}\n\n"
        f"✅ تعداد دعوت‌های موفق: <b>{invited_count}</b> نفر"
    )
    await message.answer(text)


# =====================================================================
# هندلرها: handlers/help.py
# =====================================================================
help_router = Router(name="help")

HELP_TEXT = (
    "📖 <b>راهنمای ربات MemberGir</b>\n\n"
    "🎯 <b>کسب سکه</b>: عضو کانال نمایش داده‌شده بشو، بعد روی «بررسی عضویت» بزن تا سکه بگیری. "
    "برای هر کانال فقط یک‌بار می‌تونی پاداش بگیری.\n\n"
    "📢 <b>ثبت کانال</b>: کانال خودت رو معرفی کن، تعداد عضو موردنیاز و پاداش هر عضویت رو مشخص کن "
    "تا اعضای جدید جذب کنی. ربات باید ادمین کانالت باشد و هزینه‌ی کل کمپین از موجودی‌ات کسر می‌شود.\n\n"
    "📊 <b>آمار من</b>: موجودی سکه و آخرین تراکنش‌هات رو ببین.\n\n"
    "👥 <b>دعوت دوستان</b>: با لینک اختصاصی‌ات دوستاتو دعوت کن و به ازای هر عضو جدید سکه بگیر.\n\n"
    "⚠️ سیستم فقط عضویت واقعی و تاییدشده توسط تلگرام را می‌پذیرد؛ خروج و عضویت مجدد سکه‌ی اضافه نمی‌دهد.\n\n"
    f"🎁 پاداش هر عضویت برای همه‌ی کانال‌ها ثابت و برابر <b>{FIXED_REWARD_PER_MEMBER} سکه</b> است.\n"
    "🚫 صاحب کانال نمی‌تواند بابت عضویت در کانال خودش سکه بگیرد.\n"
    "↩️ اگر بعد از گرفتن پاداش، از کانال خارج شوی، همان مقدار سکه از موجودی‌ات کسر می‌شود.\n"
    f"📌 عضویت در کانال {MANDATORY_CHANNEL_LINK} برای استفاده از ربات اجباری است."
)


@help_router.message(F.text == BTN.HELP)
async def show_help(message: Message) -> None:
    await message.answer(HELP_TEXT)


# =====================================================================
# هندلرها: handlers/menu.py (فال‌بک - باید همیشه آخر ثبت شود)
# =====================================================================
menu_router = Router(name="menu")


@menu_router.message()
async def fallback(message: Message, session: AsyncSession) -> None:
    user, _ = await get_or_create_user(session, message.from_user)
    is_admin = user.id in config.admin_ids
    await message.answer(
        "متوجه پیام شما نشدم 🤔 لطفاً از دکمه‌های منو استفاده کن.",
        reply_markup=main_menu_keyboard(is_admin=is_admin),
    )


# =====================================================================
# ثبت روترها و نقطه‌ی ورود (handlers/__init__.py + bot.py)
# =====================================================================
def register_all_handlers(dp: Dispatcher) -> None:
    """
    ترتیب ثبت روترها مهم است:
    - admin و channel_register باید قبل از earn/menu بیایند.
    - menu (فال‌بک) باید همیشه آخرین روتر ثبت‌شده باشد.
    """
    dp.include_router(start_router)
    dp.include_router(admin_router)
    dp.include_router(channel_register_router)
    dp.include_router(earn_router)
    dp.include_router(channel_events_router)
    dp.include_router(stats_router)
    dp.include_router(referral_router)
    dp.include_router(help_router)
    dp.include_router(menu_router)


async def main() -> None:
    await init_db()
    logger.info("دیتابیس آماده شد.")

    bot = Bot(
        token=config.bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher(storage=MemoryStorage())

    dp.update.middleware(DbSessionMiddleware())
    dp.message.middleware(BanCheckMiddleware())
    dp.message.middleware(MandatoryJoinMiddleware())
    dp.callback_query.middleware(BanCheckMiddleware())
    dp.callback_query.middleware(MandatoryJoinMiddleware())

    register_all_handlers(dp)

    try:
        await bot.delete_webhook(drop_pending_updates=True)
        logger.info("ربات MemberGir در حال اجراست...")
        # resolve_used_update_types باعث می‌شود آپدیت‌های chat_member (لازم برای
        # تشخیص خروج کاربر از کانال) هم از تلگرام دریافت شوند.
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        await bot.session.close()
        await close_db()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logger.info("ربات متوقف شد.")
