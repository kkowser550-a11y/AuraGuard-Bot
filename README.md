# 24/7 Multi-Group Telegram Welcome & Management Bot

এই প্যাকেজটি **Railway** এবং **Render** (Background Worker)-এ ২৪/৭ চালানোর জন্য তৈরি করা হয়েছে।

## ফাইলের তালিকা
- `bot.py` — মূল টেলিগ্রাম বট (Async ইমেজ জেনারেটর, Rate Limiter, SQLite WAL, কাস্টমাইজেশন ও মডারেশন)
- `requirements.txt` — প্রয়োজনীয় Python প্যাকেজ
- `Procfile` — Railway / Worker স্টার্ট কমান্ড
- `railway.json` — Railway ডিপ্লয়মেন্ট কনফিগারেশন
- `render.yaml` — Render Background Worker + Persistent Disk কনফিগারেশন
- `Dockerfile` — কন্টেইনার ডিপ্লয়মেন্টের জন্য
- `.env.example` — প্রয়োজনীয় Environment Variables-এর নমুনা

## Railway-তে ডিপ্লয় করার নিয়ম
1. এই জিপ ফাইল আনজিপ করে GitHub রিপোজিটরিতে আপলোড করুন (অথবা Railway CLI ব্যবহার করুন)।
2. Railway-তে নতুন প্রজেক্ট তৈরি করে রিপোজিটরি কানেক্ট করুন।
3. **Variables** ট্যাবে গিয়ে `BOT_TOKEN` সেট করুন (এবং চাইলে `DEFAULT_OWNER_NAME`, `DEFAULT_OWNER_LINK`)।
4. পারসিস্ট্যান্ট ডাটাবেসের জন্য Volume অ্যাড করে `DB_PATH=/data/welcome_bot.db` সেট করলে রিস্টার্টেও গ্রুপ সেটিংস হারাবে না।

## Render-এ ডিপ্লয় করার নিয়ম
1. Render ড্যাশবোর্ডে **New +** -> **Blueprint** বা **Background Worker** সিলেক্ট করুন।
2. `render.yaml` অনুযায়ী `worker` সার্ভিস তৈরি হবে।
3. Environment Variables-এ আপনার `BOT_TOKEN` বসিয়ে Deploy করুন।

## BotFather সেটিংস
- `@BotFather` থেকে `/setprivacy` দিয়ে **Disable** করুন যাতে বট গ্রুপের মেসেজ/কাস্টমাইজেশন নির্দেশ ঠিকমতো পায়।
- গ্রুপে বটকে অ্যাড করে **Delete messages**, **Ban users** ও **Pin messages** পারমিশন দিন।
