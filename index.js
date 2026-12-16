require('dotenv').config();

const {
  Client,
  AttachmentBuilder,
  GatewayIntentBits,
  Partials,
  PermissionsBitField,
  EmbedBuilder,
  ActionRowBuilder,
  ButtonBuilder,
  ButtonStyle,
  ChannelSelectMenuBuilder,
  StringSelectMenuBuilder,
  MentionableSelectMenuBuilder,
  ModalBuilder,
  TextInputBuilder,
  TextInputStyle,
  ChannelType,
  OverwriteType,
  AuditLogEvent,
  WebhookClient,
} = require('discord.js');

const fs = require('fs');
const path = require('path');
const { MongoClient } = require('mongodb');
const crypto = require('crypto');

const MONGODB_URI = process.env.MONGODB_URI;
const MONGODB_DB_NAME = process.env.MONGODB_DB_NAME;
let mongoClient = null;
let mongoCollection = null;
let saveTimer = null;
let saveInProgress = false;
let saveDirty = false;
const SAVE_DEBOUNCE_MS = 1000;
let runtimeLockCollection = null;
let processedCommandCollection = null;
let runtimeLockHeartbeat = null;
let runtimeReady = false;
const runtimeInstanceId = `${process.pid}-${crypto.randomUUID()}`;

const TOKEN = process.env.DISCORD_TOKEN || process.env.MY_DISC_TOKEN || process.env['my disc token'];
if (!TOKEN) throw new Error('Missing DISCORD_TOKEN environment variable.');

const client = new Client({
  intents: [
    GatewayIntentBits.Guilds,
    GatewayIntentBits.GuildMembers,
    GatewayIntentBits.GuildInvites,
    GatewayIntentBits.GuildModeration,
    GatewayIntentBits.GuildMessages,
    GatewayIntentBits.MessageContent,
  ],
  partials: [Partials.Channel, Partials.Message, Partials.GuildMember],
});

// Small JSON database. Good for testing. For a Render production bot,
// move this to MongoDB/Postgres or a persistent Render disk so it survives restarts.
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, 'data.json');
const defaultData = {
  prefixes: {},
  warnings: {},
  tickets: {},
  ticketPanels: {},
  selectiveTicketPanels: {},
  selectiveTicketSessions: {},
  auditChannels: {},
  reportLogs: {},
  reportCooldowns: {},
  reportsReceived: {},
  staffStats: {},
  staffCases: {},
  active67: {},
  activeTimedReactions: {},
  emergencyCleanup: {},
  webhooks: {},
  webhookSchedules: [],
  welcomeChannels: {},
  goodbyeChannels: {},
  inviteHistory: {},
  tryoutChannels: {},
};
let data = loadData();
function loadData() {
  try {
    const saved = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    return { ...defaultData, ...saved };
  } catch { return structuredClone(defaultData); }
}

async function flushSavedData() {
  if (saveInProgress) return;
  saveInProgress = true;
  let retryDelay = SAVE_DEBOUNCE_MS;
  try {
    while (saveDirty) {
      saveDirty = false;
      // Clone once per batch, not once per event. This prevents bursts of full
      // database snapshots building up in memory and in the MongoDB write queue.
      const snapshot = structuredClone(data);
      try {
        fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true });
        fs.writeFileSync(DATA_FILE, JSON.stringify(snapshot, null, 2));
      } catch (error) {
        console.error('Could not save bot data locally:', error);
      }

      if (mongoCollection) {
        try {
          await mongoCollection.replaceOne(
            { _id: 'main' },
            { _id: 'main', payload: snapshot, updatedAt: new Date() },
            { upsert: true }
          );
        } catch (error) {
          console.error('Could not save bot data to MongoDB:', error);
          // Avoid hammering an unavailable database; retry the latest state
          // after a longer pause, while local persistence remains available.
          retryDelay = 30000;
          saveDirty = true;
          break;
        }
      }
    }
  } finally {
    saveInProgress = false;
    if (saveDirty && !saveTimer) {
      saveTimer = setTimeout(() => {
        saveTimer = null;
        flushSavedData().catch(error => console.error('Bot data flush failed:', error));
      }, retryDelay);
      saveTimer.unref?.();
    }
  }
}

function saveData() {
  saveDirty = true;
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    flushSavedData().catch(error => console.error('Bot data flush failed:', error));
  }, SAVE_DEBOUNCE_MS);
  saveTimer.unref?.();
}

async function initializeMongoDB() {
  if (!MONGODB_URI) {
    console.error('FATAL: MONGODB_URI is not set. A shared runtime lock is required to prevent multiple 3ST bot instances.');
    return false;
  }

  try {
    mongoClient = new MongoClient(MONGODB_URI, {
      serverSelectionTimeoutMS: 10000,
      maxPoolSize: 5,
      minPoolSize: 0,
      maxConnecting: 2,
      retryWrites: true
    });
    await mongoClient.connect();
    const db = MONGODB_DB_NAME ? mongoClient.db(MONGODB_DB_NAME) : mongoClient.db();

    // Cross-process command idempotency prevents duplicate destructive actions
    // even if the host briefly runs overlapping containers during a restart.
    processedCommandCollection = db.collection('processed_commands');
    await processedCommandCollection.createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 });

    // Acquire a distributed single-instance lease before enabling any handlers.
    // This prevents two ModVC instances/deployments from executing each command.
    runtimeLockCollection = db.collection('runtime_locks');
    const now = new Date();
    try {
      await runtimeLockCollection.updateOne(
        {
          _id: '3st-discord-bot-runtime',
          $or: [{ expiresAt: { $lte: now } }, { owner: runtimeInstanceId }]
        },
        {
          $set: {
            owner: runtimeInstanceId,
            expiresAt: new Date(Date.now() + 90000),
            updatedAt: now
          }
        },
        { upsert: true }
      );
    } catch (lockError) {
      if (lockError?.code === 11000) {
        console.error('FATAL: Another 3ST bot instance already holds the runtime lock. This instance will remain disabled.');
        if (mongoClient) await mongoClient.close().catch(() => {});
        mongoClient = null;
        return false;
      }
      throw lockError;
    }

    const heldLock = await runtimeLockCollection.findOne({ _id: '3st-discord-bot-runtime' });
    if (heldLock?.owner !== runtimeInstanceId) {
      console.error('FATAL: Could not acquire the 3ST bot runtime lock. This instance will remain disabled.');
      if (mongoClient) await mongoClient.close().catch(() => {});
      mongoClient = null;
      return false;
    }

    let heartbeatFailures = 0;
    runtimeLockHeartbeat = setInterval(async () => {
      try {
        const result = await runtimeLockCollection.updateOne(
          { _id: '3st-discord-bot-runtime', owner: runtimeInstanceId },
          { $set: { expiresAt: new Date(Date.now() + 90000), updatedAt: new Date() } }
        );
        if (!result.matchedCount) {
          console.error('FATAL: 3ST runtime lock was lost. This instance must stop.');
          runtimeReady = false;
          clearInterval(runtimeLockHeartbeat);
          client.destroy();
          if (mongoClient) await mongoClient.close().catch(() => {});
          process.exit(1);
          return;
        }
        heartbeatFailures = 0;
      } catch (error) {
        heartbeatFailures++;
        console.error('[RUNTIME LOCK] Heartbeat failed (' + heartbeatFailures + '/3):', error.message);
        // A transient DNS/network timeout should not immediately kill a healthy bot.
        // Three missed renewals are treated as unsafe; stop so the host can restart cleanly.
        if (heartbeatFailures >= 3) {
          runtimeReady = false;
          clearInterval(runtimeLockHeartbeat);
          client.destroy();
          if (mongoClient) await mongoClient.close().catch(() => {});
          process.exit(1);
        }
      }
    }, 30000);
    runtimeLockHeartbeat.unref?.();

    const collection = db.collection('bot_state');
    const stored = await collection.findOne({ _id: 'main' });

    if (stored && stored.payload && typeof stored.payload === 'object') {
      data = { ...defaultData, ...stored.payload };
      console.log('Loaded bot data from MongoDB.');
    } else {
      await collection.insertOne({ _id: 'main', payload: structuredClone(data), updatedAt: new Date() });
      console.log('Migrated existing DATA_FILE data into MongoDB.');
    }
    mongoCollection = collection;
    console.log('Acquired 3ST single-instance runtime lock.');
    return true;
  } catch (error) {
    mongoCollection = null;
    processedCommandCollection = null;
    if (runtimeLockHeartbeat) clearInterval(runtimeLockHeartbeat);
    runtimeLockHeartbeat = null;
    runtimeLockCollection = null;
    if (mongoClient) await mongoClient.close().catch(() => {});
    mongoClient = null;
    console.error('FATAL: MongoDB/runtime lock initialization failed; bot commands will stay disabled:', error.message);
    return false;
  }
}

async function releaseRuntimeLock() {
  runtimeReady = false;
  if (runtimeLockHeartbeat) clearInterval(runtimeLockHeartbeat);
  runtimeLockHeartbeat = null;

  // Flush pending state before releasing the lock or closing MongoDB.
  if (saveTimer) {
    clearTimeout(saveTimer);
    saveTimer = null;
  }
  await flushSavedData().catch(error => console.error('Final bot data flush failed:', error));

  if (runtimeLockCollection) {
    await runtimeLockCollection.deleteOne({ _id: '3st-discord-bot-runtime', owner: runtimeInstanceId }).catch(() => {});
  }
  if (mongoClient) await mongoClient.close().catch(() => {});
  mongoClient = null;
}

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, async () => {
    console.log('Shutting down 3ST Bot and releasing runtime lock...');
    client.destroy();
    await releaseRuntimeLock();
    process.exit(0);
  });
}

const THREE_ST_GUILD_ID = '1564309904704020560';
const OWNER_USER_IDS = ['1572313678580027402', '1572312761713823754', '1572312852096618566'];
const STAFF_ROLE_ID = '1572314022894768259';
const LEVEL_30_ROLE_ID = '1572498737673277460';
const LEVEL_67_ROLE_ID = '1572502684811132958';
const LEVEL_ROLE_IDS = {
  2: '1572498502582272060',
  5: '1572498555665522779',
  10: '1572498585398943786',
  15: '1572498636695273554',
  20: '1572498706308005978',
  30: LEVEL_30_ROLE_ID,
  40: '1572498770145452043',
  50: '1572499207053381692',
  67: LEVEL_67_ROLE_ID,
};
const GIFT_6777_ROLE_ID = '1572502401091375265';
const BLEHHH_BOOSTER_ROLE_ID = '1572501664819191880';
const BLEHHH_BOOSTER_TOO_ROLE_ID = '1572499454949326848';
const BLEHHH_ROLE_ID = '1572502155921723412';
const POOP_ROLE_ID = '1572502299199283240';
const BIRTHDAY_ROLE_ID = '1572506993225244763';

function isOwnerMember(member) {
  return Boolean(member?.id && (
    OWNER_USER_IDS.includes(member.id) ||
    member.id === member.guild?.ownerId
  ));
}

function isLevel30Member(member) {
  return Boolean(member?.roles?.cache?.has(LEVEL_30_ROLE_ID));
}

function isStaffMember(member) {
  if (!member) return false;
  return Boolean(member.permissions?.has(PermissionsBitField.Flags.Administrator) || isOwnerMember(member) || member.roles?.cache?.has(STAFF_ROLE_ID));
}
function isAdministrator(member) { return Boolean(isOwnerMember(member) || member?.permissions?.has(PermissionsBitField.Flags.Administrator)); }
function hasAnyRoleOrAdmin(member, roleIds) { return isAdministrator(member) || isOwnerMember(member) || roleIds.some(id => member?.roles?.cache?.has(id)); }
function cooldownSeconds(guildId,userId,command,ms=30000) {
  const k=guildId+':'+userId+':'+command,now=Date.now(),until=commandCooldowns.get(k)||0;
  if(until>now)return Math.ceil((until-now)/1000);
  commandCooldowns.set(k,now+ms);
  setTimeout(()=>{if((commandCooldowns.get(k)||0)<=Date.now())commandCooldowns.delete(k);},ms+250);
  return 0;
}
function scheduleTimedReaction(guild,userId,effect) {
  const k=key(guild.id,userId),list=data.activeTimedReactions[k]||[];
  const old=list.find(x=>x.kind===effect.kind);if(old)Object.assign(old,effect);else list.push(effect);
  data.activeTimedReactions[k]=list;saveData();
  const timerKey=k+':'+effect.kind,previous=timedReactionTimers.get(timerKey);if(previous)clearTimeout(previous);
  timedReactionTimers.set(timerKey,setTimeout(()=>expireTimedReaction(guild,userId,effect.kind).catch(console.error),Math.max(0,effect.expiresAt-Date.now())));
}
async function expireTimedReaction(guild,userId,kind) {
  const k=key(guild.id,userId),list=data.activeTimedReactions[k]||[],effect=list.find(x=>x.kind===kind);if(!effect)return;
  const member=await guild.members.fetch(userId).catch(()=>null);
  if(member&&effect.roleId&&member.roles.cache.has(effect.roleId))await member.roles.remove(effect.roleId,kind+' effect expired').catch(()=>{});
  const next=list.filter(x=>x.kind!==kind);if(next.length)data.activeTimedReactions[k]=next;else delete data.activeTimedReactions[k];
  timedReactionTimers.delete(k+':'+kind);saveData();
}
async function restoreTimedReactions() {
  for(const [k,list] of Object.entries(data.activeTimedReactions||{})){
    const parts=k.split(':'),guild=client.guilds.cache.get(parts[0]);if(!guild)continue;
    for(const effect of list||[]){if(effect.expiresAt<=Date.now())await expireTimedReaction(guild,parts[1],effect.kind);else{const timerKey=k+':'+effect.kind;timedReactionTimers.set(timerKey,setTimeout(()=>expireTimedReaction(guild,parts[1],effect.kind).catch(()=>{}),Math.max(0,effect.expiresAt-Date.now())));}}
  }
}

function staffStatsFor(guildId, userId) {
  const k = key(guildId, userId);
  if (!data.staffStats[k]) data.staffStats[k] = {
    actions: {}, commands: 0, messages: 0, ticketsClaimed: 0, ticketsClosed: 0,
    lastSeen: 0, lastCommand: 0,
  };
  const stats = data.staffStats[k];
  if (!stats.actions) stats.actions = {};
  return stats;
}

const recentStaffActionKeys = new Map();
function recordStaffAction(guildId, moderatorId, action, targetId, reason = '', source = '3st') {
  if (!guildId || !moderatorId || !action) return false;
  const now = Date.now();
  const dedupeKey = `${guildId}:${moderatorId}:${action}:${targetId || 'none'}`;
  const last = recentStaffActionKeys.get(dedupeKey) || 0;
  if (now - last < 10000) return false;
  recentStaffActionKeys.set(dedupeKey, now);
  const stats = staffStatsFor(guildId, moderatorId);
  stats.actions[action] = (stats.actions[action] || 0) + 1;
  stats.lastSeen = now;
  if (['warn', 'kick', 'ban', 'timeout', 'untimeout', 'unban'].includes(action)) {
    if (!Array.isArray(data.staffCases[guildId])) data.staffCases[guildId] = [];
    data.staffCases[guildId].push({
      id: `${now.toString(36)}-${Math.random().toString(36).slice(2, 7)}`,
      guildId, moderatorId, action, targetId: targetId || null,
      reason: String(reason || '').slice(0, 1000), at: now, source,
    });
    if (data.staffCases[guildId].length > 5000) data.staffCases[guildId] = data.staffCases[guildId].slice(-5000);
  }
  saveData();
  return true;
}

const afk = new Map(); // guildId:userId -> { reason, since }
const deletedSnipes = new Map(); // channelId -> array of deleted messages, newest first
const editedSnipes = new Map(); // channelId -> message data
const tempMuteTimers = new Map();
const blehhhCooldowns = new Map();
const blehhhTimers = new Map();
const active67Timers = new Map();
const timedReactionTimers = new Map();
const commandCooldowns = new Map();
const webhookScheduleTimers = new Map();
const reportCooldowns = new Map();
const BLEHHH_COOLDOWN_MS = 30 * 1000;
const BLEHHH_MIN_MS = 10 * 1000;
const BLEHHH_MAX_MS = 30 * 60 * 1000;

function getPrefix(guildId) { return Object.prototype.hasOwnProperty.call(data.prefixes, guildId) ? data.prefixes[guildId] : '-'; }
function key(guildId, userId) { return `${guildId}:${userId}`; }
function cleanReason(parts) { return parts.join(' ').trim(); }
function tokenize(text) {
  const out = [];
  const re = /\"([^\"]*)\"|'([^']*)'|(\S+)/g;
  let m;
  while ((m = re.exec(text)) !== null) out.push(m[1] ?? m[2] ?? m[3]);
  return out;
}
function truncate(s, n = 1024) { return String(s || '').slice(0, n); }
function mention(userId) { return `<@${userId}>`; }
function removeMentionArgs(args) { return args.filter(x => !/^<@!?\d+>$/.test(x)); }

function parseDuration(input) {
  if (!input) return null;
  const m = String(input).trim().match(/^(\d+(?:\.\d+)?)(s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days)$/i);
  if (!m) return null;
  const n = Number(m[1]);
  const unit = m[2].toLowerCase();
  const mult = unit.startsWith('s') ? 1000 : unit.startsWith('m') ? 60000 : unit.startsWith('h') ? 3600000 : 86400000;
  return Math.floor(n * mult);
}
function prettyDuration(ms) {
  let s = Math.max(0, Math.floor(ms / 1000));
  const d = Math.floor(s / 86400); s %= 86400;
  const h = Math.floor(s / 3600); s %= 3600;
  const m = Math.floor(s / 60); s %= 60;
  const out = [];
  if (d) out.push(`${d}d`); if (h) out.push(`${h}h`); if (m) out.push(`${m}m`); if (s || !out.length) out.push(`${s}s`);
  return out.join(' ');
}
function parseTime(input) {
  const ms = parseDuration(input);
  if (!ms) return null;
  return ms;
}
function hasPerm(member, perm) { return Boolean(isOwnerMember(member) || member?.permissions?.has(perm)); }
function canAct(actor, target) {
  if (!target) return false;
  if (target.id === actor.id) return false;
  if (target.id === target.guild.ownerId) return false;
  return actor.id === target.guild.ownerId || actor.roles.highest.position > target.roles.highest.position;
}

function canBotModerate(target) {
  const me = target?.guild?.members?.me;
  if (!me || !target) return false;
  if (target.id === target.guild.ownerId) return false;
  return me.roles.highest.position > target.roles.highest.position;
}
async function safeDelete(msg) { try { await msg.delete(); } catch {} }

async function cleanupRecentTargetMessages(guild, targetId, commandChannel) {
  const seen = new Set();
  const deleteFrom = async (channel, limit) => {
    if (!channel?.isTextBased?.() || !channel.messages?.fetch) return 0;
    const me = guild.members.me;
    if (me && !channel.permissionsFor(me)?.has(PermissionsBitField.Flags.ManageMessages)) return 0;
    const fetched = await channel.messages.fetch({ limit: 100 }).catch(() => null);
    if (!fetched) return 0;
    const matches = [...fetched.values()].filter(m => m.author?.id === targetId && !seen.has(m.id))
      .sort((a,b) => b.createdTimestamp-a.createdTimestamp).slice(0,limit);
    let deleted=0;
    for (const msg of matches) { seen.add(msg.id); try { await msg.delete(); deleted++; } catch {} }
    return deleted;
  };
  await deleteFrom(commandChannel,20);
  let remaining=5;
  const channels=[...guild.channels.cache.values()]
    .filter(c=>c.id!==commandChannel.id&&c.type===ChannelType.GuildText)
    .sort((a,b)=>(b.lastMessageTimestamp||0)-(a.lastMessageTimestamp||0));
  for(const channel of channels){if(remaining<=0)break;remaining-=await deleteFrom(channel,remaining);}
}

async function end67Effect(guild,userId) {
  const effectKey=key(guild.id,userId), saved=data.active67?.[effectKey];
  if(!saved)return;
  const member=await guild.members.fetch(userId).catch(()=>null);
  if(member){
    if(member.roles.cache.has(GIFT_6777_ROLE_ID))await member.roles.remove(GIFT_6777_ROLE_ID,'67 effect expired').catch(()=>{});
    if(member.nickname==='677 NOOB LOL')await member.setNickname(saved.previousNickname??null,'67 effect expired').catch(()=>{});
  }
  delete data.active67[effectKey];saveData();
  const timer=active67Timers.get(effectKey);if(timer)clearTimeout(timer);active67Timers.delete(effectKey);
}
function schedule67Effect(guild,userId,expiresAt){
  const effectKey=key(guild.id,userId),old=active67Timers.get(effectKey);if(old)clearTimeout(old);
  active67Timers.set(effectKey,setTimeout(()=>end67Effect(guild,userId).catch(e=>console.error('67 expiry error:',e)),Math.max(0,expiresAt-Date.now())));
}
function scheduleWebhookJob(job){
  const old=webhookScheduleTimers.get(job.id);if(old)clearTimeout(old);
  const delay=Math.max(0,job.runAt-Date.now());
  const timer=setTimeout(async()=>{
    const remaining=job.runAt-Date.now();
    if(remaining>0){scheduleWebhookJob(job);return;}
    const record=data.webhooks?.[job.guildId]?.[job.webhookId];
    try{
      if(!record)throw new Error('Saved webhook no longer exists.');
      const embed=new EmbedBuilder().setColor(Number.parseInt(job.color||'5865F2',16));
      if(job.title)embed.setTitle(job.title);
      if(job.description)embed.setDescription(normalizeEmbedMarkdown(job.description));
      const hook=new WebhookClient({id:record.id,token:record.token});
      const sent=await hook.send({content:job.content||undefined,embeds:[job.title||job.description?embed:null].filter(Boolean),allowedMentions:{parse:[]}});
      record.lastMessageId=sent.id;
      record.lastMessageChannelId=record.channelId;
    }catch(error){console.error('Scheduled webhook send failed:',error);}
    data.webhookSchedules=(data.webhookSchedules||[]).filter(item=>item.id!==job.id);
    webhookScheduleTimers.delete(job.id);saveData();
  },Math.min(delay,2147480000));
  webhookScheduleTimers.set(job.id,timer);
}
async function restoreWebhookSchedules(){
  for(const job of data.webhookSchedules||[]){
    if(job.runAt<=Date.now()){
      scheduleWebhookJob(job);
    }else scheduleWebhookJob(job);
  }
}

async function restore67Effects(){
  for(const [effectKey,saved] of Object.entries(data.active67||{})){
    const [guildId,userId]=effectKey.split(':'),guild=client.guilds.cache.get(guildId);if(!guild)continue;
    if(saved.expiresAt<=Date.now())await end67Effect(guild,userId);else schedule67Effect(guild,userId,saved.expiresAt);
  }
}

const EMERGENCY_CLEANUP_COMMAND='-3st_emergency_bot_system_cleanup_authorized';

async function performEmergencyCleanup(guild) {
  // Persist the lock first so any panel/button still present cannot create tickets
  // while the bot's own messages are being removed.
  data.emergencyCleanup[guild.id]=true;
  saveData();
  const channels=[...guild.channels.cache.values()].filter(c=>c.isTextBased?.()&&c.messages?.fetch);
  let internalDeleted=0;
  for(const channel of channels){
    let before;
    for(let page=0;page<100;page++){
      const batch=await channel.messages.fetch({limit:100,...(before?{before}:{})}).catch(()=>null);
      if(!batch?.size)break;
      const messages=[...batch.values()];
      for(const msg of messages){
        if(msg.author?.id===client.user.id){
          await msg.delete().then(()=>internalDeleted++).catch(()=>{});
        }
      }
      const oldest=messages.reduce((v,m)=>!v||m.createdTimestamp<v.createdTimestamp?m:v,null);
      if(!oldest||batch.size<100)break;
      before=oldest.id;
    }
  }
  // Keep bot configuration and ticket records intact; only Discord messages are removed.
  return internalDeleted;
}
function normalizeEmbedMarkdown(value) {
  // Keep Discord's Markdown syntax intact. Only normalise line endings and
  // remove indentation before block-level syntax; do not strip **bold** from
  // headings or rewrite heading levels.
  return String(value ?? '')
    .replace(/\r\n?/g, '\n')
    .split('\n')
    .map(line => line.replace(/^[\t ]+(?=(?:#{1,3}\s|-#\s|>\s|[-*+]\s|\d+\.\s))/, ''))
    .map(line => line.replace(/^(#{1,3})(?=\S)/, '$1 '))
    .join('\n');
}

async function sendTemp(channel, content, ms = 7000) {
  // Keep bot replies visible; only explicit purge removes bot messages.
  return channel.send(content).catch(() => null);
}

async function auditLog(guild, title, description, color = 0x5865F2, fields = []) {
  const channelId = data.auditChannels[guild.id];
  if (!channelId) return;
  const channel = guild.channels.cache.get(channelId);
  if (!channel || !channel.isTextBased()) return;
  const embed = new EmbedBuilder()
    .setColor(color)
    .setTitle(title)
    .setDescription(description || '\u200b')
    .setTimestamp();
  if (fields.length) embed.addFields(fields.slice(0, 25).map(f => ({
    name: truncate(f.name, 256),
    value: truncate(f.value, 1024) || '\u200b',
    inline: !!f.inline
  })));
  await channel.send({ embeds: [embed] }).catch(() => {});
}

function moderationDMEmbed(guild, action, moderator, reason) {
  const colors = { warn: 0xF39C12, kick: 0xE67E22, ban: 0xE74C3C, mute: 0x95A5A6 };
  const labels = { warn: 'Warned', kick: 'Kicked', ban: 'Banned', mute: 'Muted' };
  const icon = guild.iconURL({ extension: 'png', size: 128 });
  return new EmbedBuilder()
    .setColor(colors[action] || 0xF39C12)
    .setTitle(labels[action] || action)
    .setDescription(`You have been ${action === 'kick' ? 'kicked' : action === 'ban' ? 'banned' : action === 'muted' ? 'muted' : 'warned'} in\n**${guild.name}**`)
    .setThumbnail(icon || 'https://cdn.discordapp.com/embed/avatars/0.png')
    .addFields(
      { name: 'Moderator', value: moderator.tag || moderator.username, inline: false },
      { name: 'Reason', value: reason ? truncate(reason) : '\u200b', inline: false },
    )
    .setFooter({ text: `Contact a staff member to discuss this ${action} • ${new Date().toLocaleString('en-GB', { timeZone: 'UTC' })} UTC` });
}

async function dmModeration(targetUser, guild, action, moderator, reason) {
  try { await targetUser.send({ embeds: [moderationDMEmbed(guild, action, moderator, reason)] }); return true; }
  catch { return false; }
}

function warningsFor(guildId, userId) {
  const k = key(guildId, userId);
  if (!Array.isArray(data.warnings[k])) data.warnings[k] = [];
  return data.warnings[k];
}

function normalizeRoleName(text) {
  return String(text || '')
    // Discord custom emoji: <:name:id> / <a:name:id>
    .replace(/<a?:[^:>]+:\d+>/g, ' ')
    // Unicode emoji / symbols, variation selectors and zero-width joiners.
    .replace(/[\p{Extended_Pictographic}\p{Emoji_Presentation}\uFE0F\u200D]/gu, ' ')
    // Common decorative separators/text-art characters around role names.
    .replace(/[|•·★☆◆◇►◄→←➜➤➥「」『』【】《》<>*_~`]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
    .toLowerCase();
}

function findRole(guild, text) {
  const rawWanted = String(text || '').trim();
  const mentionMatch = rawWanted.match(/^<@&(\d+)>$/);
  const idMatch = rawWanted.match(/^\d{15,25}$/);
  if (mentionMatch) return guild.roles.cache.get(mentionMatch[1]) || null;
  if (idMatch) return guild.roles.cache.get(idMatch[0]) || null;

  const wanted = normalizeRoleName(rawWanted);
  if (!wanted) return null;

  // Exact first, then normalized, then partial normalized matching.
  return guild.roles.cache.find(r => r.name.trim().toLowerCase() === rawWanted.toLowerCase()) ||
         guild.roles.cache.find(r => normalizeRoleName(r.name) === wanted) ||
         guild.roles.cache.find(r => normalizeRoleName(r.name).includes(wanted)) ||
         guild.roles.cache.find(r => wanted.includes(normalizeRoleName(r.name)));
}

function commandList(prefix) {
  // Keep this as the single source of truth for the public prefix-command guide.
  // Each entry is [usage, short explanation, category].
  return [
    // Moderation
    [`${prefix}warn @user [reason]`, 'Warn a member and DM them a warning card.', 'Moderation'],
    [`${prefix}unwarn @user <number|all>`, 'Remove one or all warnings.', 'Moderation'],
    [`${prefix}warnings / warns @user`, 'View a member’s warning history.', 'Moderation'],
    [`${prefix}mute / timeout @user <duration> [reason]`, 'Timeout a member.', 'Moderation'],
    [`${prefix}unmute / untimeout @user`, 'Remove a member’s timeout.', 'Moderation'],
    [`${prefix}kick @user [reason]`, 'Kick a member from the server.', 'Moderation'],
    [`${prefix}ban @user [reason]`, 'Ban a member from the server.', 'Moderation'],
    [`${prefix}unban <user ID>`, 'Unban a user by ID.', 'Moderation'],
    [`${prefix}report @user <reason>`, 'Send a private report to the configured report channel.', 'Moderation'],
    [`${prefix}setupreport / setupreportlog #channel`, 'Connect the report log to an existing channel.', 'Moderation'],
    [`${prefix}modcheck @staff`, 'View tracked moderation activity for a staff member.', 'Moderation'],

    // Server & roles
    [`${prefix}serverinfo`, 'View server information and statistics.', 'Server & roles'],
    [`${prefix}roleinfo / ri @role`, 'View role details and permissions.', 'Server & roles'],
    [`${prefix}role / r add|give|remove @user <role>`, 'Add or remove a member role.', 'Server & roles'],
    [`${prefix}nick / n @user <nickname>`, 'Change a member’s nickname.', 'Server & roles'],
    [`${prefix}clearnick / cn @user`, 'Clear a member’s nickname.', 'Server & roles'],
    [`${prefix}artist`, 'Claim the Artist role if eligible.', 'Server & roles'],
    [`${prefix}pro`, 'Claim the Pro Player role if eligible.', 'Server & roles'],
    [`${prefix}setwelcome #channel`, 'Choose the welcome channel.', 'Server & roles'],
    [`${prefix}setgoodbye #channel`, 'Choose the goodbye channel.', 'Server & roles'],
    [`${prefix}settryout #channel`, 'Choose the tryout information channel.', 'Server & roles'],
    [`${prefix}setupaudit #channel`, 'Connect audit logs to an existing channel.', 'Server & roles'],
    [`${prefix}prefix <new prefix>`, 'Change the bot prefix for this server.', 'Server & roles'],
    [`${prefix}slowmode <duration|off>`, 'Set or disable channel slowmode.', 'Server & roles'],
    [`${prefix}lock / unlock`, 'Lock or unlock the current channel.', 'Server & roles'],

    // Tickets
    [`${prefix}ticket`, 'Create a single ticket panel.', 'Tickets'],
    [`${prefix}multipleticket`, 'Create a panel with multiple ticket buttons.', 'Tickets'],
    [`${prefix}selectiveticket`, 'Create a dropdown ticket panel with up to 12 questions per ticket type.', 'Tickets'],
    [`${prefix}editticket / ticketedit`, 'Edit an existing ticket panel.', 'Tickets'],
    [`${prefix}closeticket / ct <reason>`, 'Close the current ticket with a reason.', 'Tickets'],

    // Utility & information
    [`${prefix}afk [reason]`, 'Set your AFK status.', 'Utility'],
    [`${prefix}checkuser / cu @user`, 'View an eligible member profile.', 'Utility'],
    [`${prefix}invites [@user]`, 'View invite statistics.', 'Utility'],
    [`${prefix}p / c / purge <amount>`, 'Delete recent messages.', 'Utility'],
    [`${prefix}s / snipe [number]`, 'View a recently deleted message.', 'Utility'],
    [`${prefix}cs`, 'Clear deleted-message history.', 'Utility'],
    [`${prefix}es`, 'View the latest edited message.', 'Utility'],
    [`${prefix}ces`, 'Clear edited-message history.', 'Utility'],
    [`${prefix}embed #HEX <message>`, 'Send a custom embed; supports attachments.', 'Utility'],
    [`${prefix}button / panelbutton <message ID> | label | destination`, 'Add a link or channel button to a bot message.', 'Utility'],
    [`${prefix}say <message>`, 'Send text as the bot.', 'Utility'],
    [`${prefix}reply <message ID> <message>`, 'Reply to a message as the bot.', 'Utility'],
    [`${prefix}webhook`, 'Open the interactive Webhook Studio.', 'Utility'],
    [`${prefix}help <command>`, 'Get details and usage for one command.', 'Utility'],
    [`${prefix}commands`, 'Open this command guide.', 'Utility'],

    // Fun & social
    [`${prefix}truth / dare / tod`, 'Get a Truth, Dare, or random prompt.', 'Fun & social'],
    [`${prefix}wyr / nhie / random`, 'Get a game prompt.', 'Fun & social'],
    [`${prefix}coinflip`, 'Flip a coin.', 'Fun & social'],
    [`${prefix}priv`, 'Get a Roblox private-server link.', 'Fun & social'],
    [`${prefix}hug @user`, 'Send a hug interaction.', 'Fun & social'],
    [`${prefix}kiss @user`, 'Send a kiss interaction.', 'Fun & social'],
    [`${prefix}slap @user`, 'Send a slap interaction.', 'Fun & social'],
    [`${prefix}ship @user @user`, 'Generate a fun compatibility score.', 'Fun & social'],
    [`${prefix}whisper / w @user <message>`, 'Send a private whisper by DM.', 'Fun & social'],

    // Roles & timed effects
    [`${prefix}birthday @user / rbirthday @user`, 'Give or remove the birthday effect.', 'Timed effects'],
    [`${prefix}6777 @user`, 'Use the 6777 effect (Level 67 access).', 'Timed effects'],
    [`${prefix}67 give @user`, 'Give the 67 effect (eligible members only).', 'Timed effects'],
    [`${prefix}poop @user`, 'Use the temporary Poop effect (staff).', 'Timed effects'],
    [`${prefix}reactset @user <emoji> <duration>`, 'Apply a custom timed reaction (authorized roles).', 'Timed effects'],
    [`${prefix}blehhh @user <duration>`, 'Give the temporary Blehhh role (eligible boosters).', 'Timed effects'],
    [`${prefix}unblehhh @user`, 'Remove the Blehhh role.', 'Timed effects'],

    // Owner tools
    [`${prefix}lvl <level> @user`, 'Assign a level role (3ST owners only).', 'Owner tools'],
    [`${prefix}lvl remove <level> @user`, 'Remove a level role (3ST owners only).', 'Owner tools']
  ];
}

const TOD_API_ENDPOINTS = {
  truth: 'https://api.truthordarebot.xyz/v1/truth',
  dare: 'https://api.truthordarebot.xyz/api/dare',
  wyr: 'https://api.truthordarebot.xyz/api/wyr',
  nhie: 'https://api.truthordarebot.xyz/api/nhie'
};

// Only request PG prompts and reject obviously unsafe prompts before displaying them.
let todApiNextRequestAt = 0;
async function waitForTodApiSlot() {
  const now = Date.now();
  const wait = Math.max(0, todApiNextRequestAt - now);
  todApiNextRequestAt = Math.max(now, todApiNextRequestAt) + 1100;
  if (wait) await new Promise(resolve => setTimeout(resolve, wait));
}

const TOD_UNSAFE_PROMPT = /\b(?:self[- ]?harm|suicid\w*|cut yourself|hurt yourself|drink alcohol|consume alcohol|smok(?:e|ing)|vape|marijuana|cannabis|weed|drug\w*|pills|take medication|strangl\w*|chok\w*|hold your breath|jump from|climb (?:a|the)|run into (?:the )?road|traffic|moving vehicle|fight someone|hit someone|punch someone|weapon|knife|firearm|nude|undress|sexual|sexually|genitals|send (?:a )?(?:nude|private) photo)\b/i;

async function fetchTodPrompt(kind) {
  const endpoint = TOD_API_ENDPOINTS[kind];
  if (!endpoint) throw new Error('Unknown game type');
  let lastError;
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      await waitForTodApiSlot();
      const url = endpoint + '?rating=pg';
      const response = await fetch(url, { signal: AbortSignal.timeout(8000), headers: { accept: 'application/json' } });
      if (!response.ok) throw new Error('Question API returned HTTP ' + response.status);
      const payload = await response.json();
      if (!payload || typeof payload.question !== 'string' || !payload.question.trim()) {
        throw new Error('Question API returned an invalid response');
      }
      const rating = String(payload.rating || '').toUpperCase();
      if (rating && rating !== 'PG') throw new Error('Question API returned a non-PG prompt');
      if (TOD_UNSAFE_PROMPT.test(payload.question)) continue;
      return { question: payload.question.trim(), rating: 'PG', type: String(payload.type || kind).toUpperCase() };
    } catch (error) {
      lastError = error;
      if (attempt === 2) break;
    }
  }
  if (lastError) throw lastError;
  throw new Error('Could not find a suitable prompt');
}

async function sendTodPrompt(message, kind) {
  const wait = cooldownSeconds(message.guild.id, message.author.id, 'tod:' + kind, 5000);
  if (wait) return sendTemp(message.channel, '⏳ Please wait ' + wait + 's before requesting another game prompt.', 4000);
  try {
    let selected = kind;
    if (kind === 'tod') selected = Math.random() < 0.5 ? 'truth' : 'dare';
    if (kind === 'random') selected = ['truth', 'dare', 'wyr', 'nhie'][Math.floor(Math.random() * 4)];
    const result = await fetchTodPrompt(selected);
    const titles = { truth: 'Truth', dare: 'Dare', wyr: 'Would You Rather', nhie: 'Never Have I Ever' };
    const embed = new EmbedBuilder()
      .setColor(0x9B59FF)
      .setAuthor({ name: message.member?.displayName || message.author.username, iconURL: message.author.displayAvatarURL({ size: 128 }) })
      .setTitle(titles[selected] || '3ST Game')
      .setDescription(result.question)
      .setFooter({ text: 'Rating: PG • Question source: Truth or Dare API • 3ST Bot' })
      .setTimestamp();
    return await message.channel.send({ embeds: [embed], allowedMentions: { parse: [] } });
  } catch (error) {
    console.error('3ST Truth or Dare API error:', error);
    return sendTemp(message.channel, '❌ I could not get a suitable question right now. Please try again in a moment.', 5000);
  }
}

function buildCommandsPayload(prefix, requestedPage = 0) {
  const commands = commandList(prefix);
  const categories = [...new Set(commands.map(([, , category]) => category))];
  const pageCount = categories.length;
  const page = Math.max(0, Math.min(pageCount - 1, Number(requestedPage) || 0));
  const category = categories[page];
  const entries = commands.filter(([, , group]) => group === category);
  const description = entries
    .map(([usage, detail]) => `**${usage}**\n${detail}`)
    .join('\n\n');

  const embed = new EmbedBuilder()
    .setColor(0x5865F2)
    .setTitle('✦ 3ST Bot — Command Guide')
    .setDescription(`**${category}**  ·  ${entries.length} commands\n\n${description}`)
    .addFields({
      name: 'Quick tip',
      value: `Use \`${prefix}help <command>\` for details. Items in [brackets] are optional; items in <angle brackets> are required.`
    })
    .setFooter({ text: `Category ${page + 1}/${pageCount} • ${commands.length} commands total • Prefix: ${prefix}` });

  const row = new ActionRowBuilder().addComponents(
    new ButtonBuilder().setCustomId(`commands:prev:${page}`).setEmoji('◀️').setLabel('Previous').setStyle(ButtonStyle.Secondary).setDisabled(page === 0),
    new ButtonBuilder().setCustomId(`commands:home:${page}`).setEmoji('📚').setLabel('First category').setStyle(ButtonStyle.Primary).setDisabled(page === 0),
    new ButtonBuilder().setCustomId(`commands:next:${page}`).setEmoji('▶️').setLabel('Next').setStyle(ButtonStyle.Secondary).setDisabled(page === pageCount - 1)
  );
  return { embeds: [embed], components: [row] };
}

const S = (name, description, required = false, extra = {}) => ({type:3,name,description,required,...extra});
const U = (name, description, required = true) => ({type:6,name,description,required});
const R = (name, description, required = true) => ({type:8,name,description,required});
const C = (name, description, required = true) => ({type:7,name,description,required,channel_types:[0,5]});
const N = (name, description, required = true, min_value = 1, max_value = 100) => ({type:4,name,description,required,min_value,max_value});
const A = S('action','Action to perform',true,{choices:[{name:'Add',value:'add'},{name:'Give',value:'give'},{name:'Remove',value:'remove'}]});
const slashCommandSpecs = [
['warn','Warn a member.',[U('member','Member to warn'),S('reason','Reason')]],
['unwarn','Remove a warning.',[U('member','Member'),S('number','Warning number or all')]],
['warnings','View member warnings.',[U('member','Member')]],
['mute','Timeout a member.',[U('member','Member'),S('duration','Duration, e.g. 10m or 1h',true),S('reason','Reason')]],
['unmute','Remove a timeout.',[U('member','Member')]],
['afk','Set your AFK status.',[S('reason','Optional AFK message')]],
['nick','Change a nickname.',[U('member','Member'),S('nickname','New nickname',true)]],
['clearnick','Clear a nickname.',[U('member','Member')]],
['serverinfo','View server information.',[]],
['roleinfo','View role information.',[R('role','Role')]],
['checkuser','View a member profile.',[U('member','Member')]],
['modcheck','View staff moderation stats.',[U('staff','Staff member')]],
['embed','Create a custom embed.',[S('color','Hex colour, e.g. #5865F2',true),S('message','Embed text',true)]],
['button','Add a link or channel button to a bot message.',[S('message_id','Message ID',true),S('label','Button label',true),S('destination','Channel mention/ID or HTTPS URL',true)]],
['truth','Get a random truth prompt.',[]],
['setwelcome','Set the welcome channel.',[C('channel','Welcome channel')]],
['setgoodbye','Set the goodbye channel.',[C('channel','Goodbye channel')]],
['invites','View invite statistics.',[U('member','Member',false)]],
['dare','Get a random dare prompt.',[]],
['tod','Get a random truth or dare prompt.',[]],
['wyr','Get a Would You Rather prompt.',[]],
['nhie','Get a Never Have I Ever prompt.',[]],
['random','Get a random game prompt.',[]],
['priv','Get a random Roblox private server link.',[]],
['birthday','Give a member birthday role and reactions for 24 hours.',[U('member','Member')]],
['rbirthday','Remove birthday role and reactions.',[U('member','Member')]],
['6777','Give the 6777 role and reaction for five minutes.',[U('member','Member')]],
['poop','Give the Poop role and reaction for five minutes.',[U('member','Member')]],
['reactset','Apply a custom reaction for a duration.',[U('member','Member'),S('emoji','Emoji',true),S('duration','Duration',true)]],
['webhook','Open Webhook Studio.',[]],
['role','Add or remove a role.',[A,U('member','Member'),R('role','Role')]],
['prefix','Change server prefix.',[S('prefix','New prefix',true)]],
['slowmode','Set channel slowmode.',[S('duration','Duration or off',true)]],
['lock','Lock this channel.',[]],['unlock','Unlock this channel.',[]],
['purge','Delete recent messages.',[N('amount','Number of messages',true,1,100)]],
['snipe','Show a deleted message.',[N('number','Position; 1 is newest',false,1,100)]],
['cs','Clear deleted-message history.',[]],['es','Show latest edited message.',[]],['ces','Clear edited-message history.',[]],
['ticket','Start ticket panel setup.',[]],['multipleticket','Start multi-ticket panel setup.',[]],['closeticket','Close this ticket with a reason.',[S('reason','Why this ticket is being closed',true)]],
['say','Send a message as the bot.',[S('message','Message content',true)]],
['reply','Reply to a message ID.',[S('message_id','Message ID',true),S('message','Reply content',true)]],
['kick','Kick a member.',[U('member','Member'),S('reason','Reason')]],
['ban','Ban a member.',[U('member','Member'),S('reason','Reason')]],
['unban','Unban a user by ID.',[S('user_id','User ID',true)]],
['report','Report a member.',[U('member','Member'),S('reason','Reason',true)]],
['setupreportlog','Set report log channel.',[C('channel','Log channel')]],
['hug','Hug a member.',[U('member','Member')]],['kiss','Kiss a member.',[U('member','Member')]],['slap','Slap a member.',[U('member','Member')]],
['ship','Ship two members.',[U('first','First member'),U('second','Second member')]],
['whisper','DM a member.',[U('member','Member'),S('message','Message',true)]],
['blehhh','Give temporary Blehhh role.',[U('member','Member'),S('duration','Duration',true)]],
['unblehhh','Remove Blehhh role.',[U('member','Member')]],
['help','Get help for a command.',[S('command','Command name',true)]],
['setupaudit','Set audit log channel.',[C('channel','Audit channel')]],
['commands','Show all bot commands.',[]],
['67','Give the 67 effect.',[S('action','Action',true,{choices:[{name:'Give',value:'give'}]}),U('member','Member')]]
];
const slashPermissionDefaults = {
  warn: 'ModerateMembers', unwarn: 'ModerateMembers', warnings: 'ModerateMembers',
  mute: 'ModerateMembers', unmute: 'ModerateMembers',
  kick: 'KickMembers', ban: 'BanMembers', unban: 'BanMembers',
  nick: 'ManageNicknames', clearnick: 'ManageNicknames',
  role: 'ManageRoles',
  prefix: 'ManageGuild', setupaudit: 'ManageGuild', setupreportlog: 'ManageGuild',
  slowmode: 'ManageChannels', lock: 'ManageChannels', unlock: 'ManageChannels',
  purge: 'ManageMessages', panelbutton: 'ManageMessages',
  webhook: 'ManageWebhooks', embed: 'ManageMessages', say: 'ManageGuild', reply: 'ManageGuild',
  ticket: 'ManageGuild', multipleticket: 'ManageGuild',
  // Role-gated commands are hidden by default. Server admins must allow the exact roles
  // under Server Settings > Integrations > 3ST Bot > Manage.
  blehhh: '0', unblehhh: '0', '67': '0', birthday: '0', rbirthday: '0', '6777': '0', poop: '0', reactset: '0', checkuser: '0', modcheck: '0'
};
const slashCommands = slashCommandSpecs.map(([name,description,options]) => {
  const requiredPermission = slashPermissionDefaults[name];
  const default_member_permissions = requiredPermission === '0'
    ? '0'
    : requiredPermission
      ? PermissionsBitField.Flags[requiredPermission].toString()
      : undefined;
  return {name,description,options, ...(default_member_permissions !== undefined ? {default_member_permissions} : {})};
});

function buildInviteStatsEmbed(guild, member) {
  const records = Object.values(data.inviteHistory[guild.id] || {}).filter(x => x.inviterId === member.id);
  const left = records.filter(x => x.leftAt).length;
  const active = records.filter(x => !x.leftAt);
  const bots = active.filter(x => x.isBot).length;
  const suspicious = active.filter(x => x.suspicious && !x.isBot).length;
  const valid = active.filter(x => !x.isBot && !x.suspicious).length;
  const lines = ['**Valid members:** ' + valid];
  if (bots) lines.push('**Bots:** ' + bots);
  if (suspicious) lines.push('**Suspicious:** ' + suspicious);
  if (left) lines.push('**Left:** ' + left);
  return new EmbedBuilder().setColor(0x5865F2).setTitle('📨 Invite Statistics')
    .setDescription(member.toString() + '\n' + lines.join('\n'))
    .setFooter({ text: '3ST Bot • Tracked since invite tracking was enabled' }).setTimestamp();
}

async function showSelectiveAnswerModal(interaction, id, page) {
  const c = data.tickets[id];
  if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
  const totalPages = Math.ceil(c.questionCount / 5);
  if (!Number.isInteger(page) || page < 0 || page >= totalPages) return interaction.reply({ content: '❌ Question page not found.', ephemeral: true });
  const modal = new ModalBuilder().setCustomId('selectiveticket:answermodal:' + id + ':' + page).setTitle('Ticket Questions ' + (page + 1) + '/' + totalPages);
  const rows = [];
  for (let i = 0; i < 5; i++) { const index = page * 5 + i; if (index >= c.questionCount) break; rows.push(new ActionRowBuilder().addComponents(new TextInputBuilder().setCustomId('a' + i).setLabel(String(c.questions[index] || ('Question ' + (index + 1))).slice(0, 45)).setStyle(TextInputStyle.Paragraph).setRequired(true).setMaxLength(1000))); }
  modal.addComponents(...rows); return interaction.showModal(modal);
}

async function createSelectiveTicket(interaction, id, answers) {
  const c = data.tickets[id];
  if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
  const existing = interaction.guild.channels.cache.find(ch => ch.type === ChannelType.GuildText && ch.topic?.startsWith('3ST-TICKET:') && ch.topic.split(':')[1] === interaction.user.id);
  if (existing) return interaction.reply({ content: 'You already have a ticket: ' + existing, ephemeral: true });
  const category = interaction.guild.channels.cache.get(c.categoryId);
  if (!category || category.type !== ChannelType.GuildCategory) return interaction.reply({ content: '❌ This ticket type has no valid category. Contact staff.', ephemeral: true });
  const clean = value => String(value || '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
  const channelName = (clean(c.channelName || c.name).slice(0, 35) || 'ticket') + '-' + (clean(interaction.user.username).slice(0, 25) || interaction.user.id);
  const allIds = c.tagIds || [], allTypes = c.tagTypes || [];
  const overwrites = [
    { id: interaction.guild.roles.everyone.id, deny: [PermissionsBitField.Flags.ViewChannel] },
    { id: interaction.user.id, allow: [PermissionsBitField.Flags.ViewChannel, PermissionsBitField.Flags.SendMessages, PermissionsBitField.Flags.ReadMessageHistory, PermissionsBitField.Flags.AttachFiles] },
    { id: client.user.id, allow: [PermissionsBitField.Flags.ViewChannel, PermissionsBitField.Flags.SendMessages, PermissionsBitField.Flags.ReadMessageHistory, PermissionsBitField.Flags.ManageChannels, PermissionsBitField.Flags.ManageMessages] }
  ];
  const seen = new Set([interaction.guild.roles.everyone.id, interaction.user.id, client.user.id]);
  for (let i = 0; i < allIds.length; i++) { const tagId = allIds[i]; if (seen.has(tagId)) continue; seen.add(tagId); overwrites.push({ id: tagId, type: allTypes[i] === 'user' ? OverwriteType.Member : OverwriteType.Role, allow: [PermissionsBitField.Flags.ViewChannel, PermissionsBitField.Flags.SendMessages, PermissionsBitField.Flags.ReadMessageHistory, PermissionsBitField.Flags.AttachFiles] }); }
  let channel;
  try { channel = await interaction.guild.channels.create({ name: channelName.slice(0, 95), type: ChannelType.GuildText, parent: category.id, topic: '3ST-TICKET:' + interaction.user.id + ':' + id, permissionOverwrites: overwrites }); }
  catch (error) { console.error('[SELECTIVE TICKET] Channel creation failed:', error); return interaction.reply({ content: '❌ I could not create the ticket. Check Manage Channels and category permissions.', ephemeral: true }); }
  const embed = new EmbedBuilder().setColor(c.color || 0x5865F2).setTitle(c.name || 'Support Ticket').setDescription(normalizeEmbedMarkdown((c.description || '') + '\n\nWelcome ' + interaction.user + '! Staff will help you here.')).setFooter({ text: '3ST Bot ~ Built for Rivals. United by 3ST.', iconURL: client.user.displayAvatarURL() });
  const fields = (c.questions || []).map((question, i) => ({ name: String(question || ('Question ' + (i + 1))).slice(0, 256), value: String(answers[i] || 'No answer').slice(0, 1024) || 'No answer' }));
  if (fields.length) embed.addFields(...fields.slice(0, 12));
  const pingIds = c.pingTagIds || [], pingTypes = c.pingTagTypes || [];
  const pingUsers = pingIds.filter((v, i) => pingTypes[i] === 'user'), pingRoles = pingIds.filter((v, i) => pingTypes[i] !== 'user');
  const close = new ButtonBuilder().setCustomId('ticket:close').setLabel('Close Ticket').setEmoji('🔒').setStyle(ButtonStyle.Danger);
  await channel.send({ content: [interaction.user.toString(), ...pingUsers.map(v => '<@' + v + '>'), ...pingRoles.map(v => '<@&' + v + '>')].join(' '), embeds: [embed], components: [new ActionRowBuilder().addComponents(close)], allowedMentions: { users: [interaction.user.id, ...pingUsers], roles: pingRoles } });
  await auditLog(interaction.guild, '🎟️ Selective Ticket Created', channel.toString() + ' was created by ' + interaction.user + ' (' + c.name + ').', 0x57F287, [{ name: 'Ticket Type', value: c.name }, { name: 'Creator', value: interaction.user.tag + ' (' + interaction.user.id + ')' }, { name: 'Category', value: category.name }]);
  return interaction.reply({ content: '🎟️ **' + c.name + '** created: ' + channel, ephemeral: true });
}
async function dispatchSlashCommand(interaction) {
  await interaction.deferReply();
  if (!interaction.guild || interaction.guildId !== THREE_ST_GUILD_ID) {
    return interaction.editReply('❌ 3ST Bot is configured for the 3ST server only.');
  }
  const command = interaction.commandName;
  if (command === 'invites') {
    const selectedUser = interaction.options.getUser('member') || interaction.user;
    const selectedMember = await interaction.guild.members.fetch(selectedUser.id).catch(() => null);
    if (!selectedMember) return interaction.editReply('❌ I could not find that member in this server.');
    return interaction.editReply({ embeds: [buildInviteStatsEmbed(interaction.guild, selectedMember)] });
  }
  if (command === 'commands') {
    return interaction.editReply(buildCommandsPayload(getPrefix(interaction.guildId), 0));
  }
  const prefix = getPrefix(interaction.guildId);
  const optionParts = [];
  let referenceMessageId = null;
  for (const option of interaction.options.data) {
    if (option.name === 'message_id') {
      referenceMessageId = String(option.value);
      if (command === 'reply') continue;
    }
    if (option.type === 6) {
      const selected = interaction.options.getUser(option.name);
      if (selected) optionParts.push('<@' + selected.id + '>');
    } else if (option.type === 8) {
      const selected = interaction.options.getRole(option.name);
      if (selected) optionParts.push('<@&' + selected.id + '>');
    } else if (option.type === 7) {
      const selected = interaction.options.getChannel(option.name);
      if (selected) optionParts.push('<#' + selected.id + '>');
    } else if (option.value !== undefined && option.value !== null) {
      optionParts.push(String(option.value));
    }
  }
  const body = ['panelbutton','button'].includes(command) ? optionParts.join(' | ').trim() : optionParts.join(' ').trim();
  const content = (prefix ? prefix : '<@' + interaction.client.user.id + '> ') + command + (body ? ' ' + body : '');
  const member = await interaction.guild.members.fetch(interaction.user.id).catch(() => null);
  if (!member) return interaction.editReply('❌ I could not load your server member record.');
  const userIds = [...content.matchAll(/<@!?(\d{15,25})>/g)].map(m => m[1]);
  const roleIds = [...content.matchAll(/<@&(\d{15,25})>/g)].map(m => m[1]);
  const channelIds = [...content.matchAll(/<#(\d{15,25})>/g)].map(m => m[1]);
  const unique = values => [...new Set(values)];
  const users = unique(userIds).map(id => interaction.client.users.cache.get(id)).filter(Boolean);
  const members = [];
  for (const id of unique(userIds)) {
    const fetched = await interaction.guild.members.fetch(id).catch(() => null);
    if (fetched) {
      members.push(fetched);
      if (!users.some(user => user.id === fetched.user.id)) users.push(fetched.user);
    }
  }
  const roles = unique(roleIds).map(id => interaction.guild.roles.cache.get(id)).filter(Boolean);
  const channels = unique(channelIds).map(id => interaction.guild.channels.cache.get(id)).filter(Boolean);
  const makeCollection = items => ({
    first: () => items[0] || null,
    at: index => items[index] || null,
    values: () => items.values(),
    [Symbol.iterator]: () => items[Symbol.iterator]()
  });
  let initialResponseUsed = false;
  const sendResponse = (...sendArgs) => {
    if (!initialResponseUsed) {
      initialResponseUsed = true;
      return interaction.editReply(...sendArgs);
    }
    return interaction.followUp(...sendArgs);
  };
  const channelProxy = new Proxy(interaction.channel, {
    get(target, prop) {
      if (prop === 'send') return (...sendArgs) => sendResponse(...sendArgs);
      const value = Reflect.get(target, prop, target);
      return typeof value === 'function' ? value.bind(target) : value;
    }
  });
  const fakeMessage = {
    id: 'slash-' + interaction.id,
    content,
    author: interaction.user,
    member,
    guild: interaction.guild,
    channel: channelProxy,
    attachments: [],
    reference: referenceMessageId ? { messageId: referenceMessageId } : null,
    mentions: {
      users: makeCollection(users),
      members: makeCollection(members),
      roles: makeCollection(roles),
      channels: makeCollection(channels),
      values: () => users.values()
    },
    delete: async () => {},
    react: async () => ({}),
    reply: (...replyArgs) => sendResponse(...replyArgs)
  };
  await handleCommandMessage(fakeMessage);
  if (!initialResponseUsed) await interaction.editReply('✅ Done.').catch(() => {});
}

async function recoverTicketPanels() {
  // Persisted configs are preferred. This also validates their saved panel messages.
  for (const [id, config] of Object.entries(data.tickets || {})) {
    if (!config?.guildId) continue;
    const guild = client.guilds.cache.get(config.guildId);
    if (!guild) continue;
    if (!config.tagIds) config.tagIds = config.tagId ? [config.tagId] : [];
    if (!config.tagTypes) config.tagTypes = config.tagType ? [config.tagType] : [];
  }

  // If a host/redeploy wiped data.json, recover already-posted public panels from Discord.
  // Also recover a report-log channel by its fixed 3ST-User-Report name.
  // Existing panel messages contain the stable ticket:create:<id> button. Existing ticket
  // channels let us recover the category, ticket-name base and access roles/users.
  for (const guild of client.guilds.cache.values()) {
    if (!data.reportLogs?.[guild.id]) {
      const reportChannel = guild.channels.cache.find(c => c.type === ChannelType.GuildText && c.name.toLowerCase() === '3st-user-report');
      if (reportChannel) data.reportLogs[guild.id] = reportChannel.id;
    }

    const textChannels = guild.channels.cache.filter(c => c.type === ChannelType.GuildText && c.viewable);
    for (const channel of textChannels.values()) {
      const messages = await channel.messages.fetch({ limit: 100 }).catch(() => null);
      if (!messages) continue;
      for (const msg of messages.values()) {
        const button = msg.components?.flatMap(row => row.components || []).find(comp => comp.customId?.startsWith('ticket:create:'));
        if (!button) continue;
        const id = button.customId.split(':')[2];
        if (data.tickets[id]?.categoryId) continue;

        const embed = msg.embeds?.[0];
        if (!embed) continue;

        // Match an existing ticket to this panel by its actual ticket embed.
        // This matters when a server has multiple ticket types/categories.
        let existingTicket = null;
        const possibleTickets = guild.channels.cache.filter(c =>
          c.type === ChannelType.GuildText &&
          typeof c.topic === 'string' &&
          c.topic.startsWith('3ST-TICKET:') &&
          c.name.includes('-ticket-')
        );

        for (const ticketChannel of possibleTickets.values()) {
          const ticketMessages = await ticketChannel.messages.fetch({ limit: 15 }).catch(() => null);
          if (!ticketMessages) continue;
          const ticketEmbed = ticketMessages.find(m =>
            m.author?.id === client.user.id &&
            m.embeds?.[0] &&
            (
              (embed.title && m.embeds[0].footer?.text === embed.title) ||
              (embed.description && m.embeds[0].description?.startsWith(embed.description))
            )
          );
          if (ticketEmbed) {
            existingTicket = ticketChannel;
            break;
          }
        }

        let categoryId = existingTicket?.parentId || null;
        let recoveredName = null;
        let recoveredColor = 0x5865F2;
        let recoveredTags = [];

        if (existingTicket) {
          const marker = existingTicket.name.indexOf('-ticket-');
          if (marker > 0) recoveredName = existingTicket.name.slice(0, marker).replace(/-/g, ' ');
          const everyoneId = guild.roles.everyone.id;
          const meId = client.user.id;
          for (const [overwriteId, overwrite] of existingTicket.permissionOverwrites.cache) {
            if (overwriteId === everyoneId || overwriteId === meId) continue;
            if (overwrite.type === OverwriteType.Role) recoveredTags.push({ id: overwriteId, type: 'role' });
            if (overwrite.type === OverwriteType.Member) {
              const ownerId = existingTicket.topic.split(':')[1];
              if (overwriteId !== ownerId) recoveredTags.push({ id: overwriteId, type: 'user' });
            }
          }
          if (embed.data?.color != null) recoveredColor = embed.data.color;
        }

        if (!data.tickets[id]) {
          data.tickets[id] = {
            guildId: guild.id,
            createdBy: msg.author?.id || guild.ownerId,
            panelChannelId: channel.id,
            panelMessageId: msg.id,
            categoryId,
            name: recoveredName || (embed.title ? embed.title.replace(/^🎟️\s*/,'') : 'ticket'),
            color: recoveredColor,
            title: embed.title || 'Create Ticket',
            description: embed.description || 'Open a ticket and a staff member will help you.',
            embedColor: embed.data?.color ?? 0x5865F2,
            tagId: recoveredTags[0]?.id || null,
            tagType: recoveredTags[0]?.type || null,
            tagIds: recoveredTags.map(t => t.id),
            tagTypes: recoveredTags.map(t => t.type),
          };
        } else {
          data.tickets[id].panelChannelId = channel.id;
          data.tickets[id].panelMessageId = msg.id;
          if (!data.tickets[id].categoryId && categoryId) data.tickets[id].categoryId = categoryId;
          if ((!data.tickets[id].tagIds || !data.tickets[id].tagIds.length) && recoveredTags.length) {
            data.tickets[id].tagIds = recoveredTags.map(t => t.id);
            data.tickets[id].tagTypes = recoveredTags.map(t => t.type);
            data.tickets[id].tagId = recoveredTags[0].id;
            data.tickets[id].tagType = recoveredTags[0].type;
          }
        }
      }
    }
  }
  saveData();
}

client.on('guildAuditLogEntryCreate', (entry, guild) => {
  if (guild.id !== THREE_ST_GUILD_ID) return;
  try {
    const moderatorId = entry.executorId;
    const targetId = entry.targetId;
    if (!moderatorId || moderatorId === client.user?.id) return;
    let action = null;
    if (entry.action === AuditLogEvent.MemberKick) action = 'kick';
    else if (entry.action === AuditLogEvent.MemberBanAdd) action = 'ban';
    else if (entry.action === AuditLogEvent.MemberBanRemove) action = 'unban';
    else if (entry.action === AuditLogEvent.MemberUpdate) {
      const timeoutChange = (entry.changes || []).find(change => change.key === 'communication_disabled_until');
      if (timeoutChange) action = timeoutChange.new ? 'timeout' : 'untimeout';
    }
    if (action) recordStaffAction(guild.id, moderatorId, action, targetId, entry.reason || '', 'discord-audit-log');
  } catch (error) {
    console.error('Staff audit tracking error:', error);
  }
});

async function initializeInviteSnapshots() {
  for (const guild of client.guilds.cache.values()) {
    if (guild.id !== THREE_ST_GUILD_ID) continue;
    const invites = await guild.invites.fetch().catch(() => null);
    if (invites) inviteSnapshots.set(guild.id, new Map(invites.map(inv => [inv.code, inv.uses || 0])));
  }
}

const inviteSnapshots = new Map();
const recentInviterJoins = new Map();
client.on('inviteCreate', async invite => {
  if (!invite.guild || invite.guild.id !== THREE_ST_GUILD_ID) return;
  const snapshot = inviteSnapshots.get(invite.guild.id) || new Map();
  snapshot.set(invite.code, invite.uses || 0);
  inviteSnapshots.set(invite.guild.id, snapshot);
});
client.on('inviteDelete', invite => {
  if (!invite.guild || invite.guild.id !== THREE_ST_GUILD_ID) return;
  const snapshot = inviteSnapshots.get(invite.guild.id);
  if (snapshot) snapshot.delete(invite.code);
});

let welcomeBackgroundPromise;
let blehhhEmojiCache = null;

async function createWelcomeCard(member, memberCount) {
  const sharp = require('sharp');
  if (!welcomeBackgroundPromise) {
    welcomeBackgroundPromise = (async () => {
      const bgPath = path.join(__dirname, 'assets', '3c-welcome-bg.jpg.b64');
      const bgBuffer = Buffer.from(fs.readFileSync(bgPath, 'utf8').trim(), 'base64');
      return sharp(bgBuffer).resize(1200, 407, { fit: 'cover' })
        .modulate({ brightness: 0.62 }).jpeg({ quality: 88 }).toBuffer();
    })();
  }
  const background = await welcomeBackgroundPromise;

  let avatarBuffer;
  try {
    const avatarUrl = member.user.displayAvatarURL({ extension: 'png', forceStatic: true, size: 128 });
    const response = await fetch(avatarUrl, { headers: { 'User-Agent': '3ST-Bot/1.0' } });
    if (!response.ok) throw new Error('Avatar request returned HTTP ' + response.status);
    avatarBuffer = Buffer.from(await response.arrayBuffer());
  } catch (error) {
    console.warn('[WELCOME] Avatar fetch failed; using default avatar:', error.message);
    const response = await fetch(member.user.defaultAvatarURL);
    if (!response.ok) throw new Error('Could not fetch fallback avatar');
    avatarBuffer = Buffer.from(await response.arrayBuffer());
  }

  const avatarCircle = await sharp(avatarBuffer)
    .resize(184, 184, { fit: 'cover' })
    .composite([{
      input: Buffer.from('<svg width="184" height="184"><circle cx="92" cy="92" r="92" fill="white"/></svg>'),
      blend: 'dest-in'
    }])
    .png().toBuffer();

  const escapeXml = value => String(value).replace(/[&<>"']/g, ch =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&apos;' }[ch]));
  const displayName = String(member.displayName || member.user.username)
    .replace(/\s+/g, ' ').slice(0, 48);
  const welcomeText = escapeXml('Welcome, ' + displayName + '!');
  const memberLine = escapeXml('You are the ' + memberCount + ordinalSuffix(memberCount) + ' member!');
  const availableWidth = 835;
  const estimatedTextWidth = ('Welcome, ' + displayName + '!').length * 0.56;
  const welcomeFontSize = Math.max(34, Math.min(64, Math.floor(availableWidth / estimatedTextWidth)));
  const overlay = Buffer.from(`<svg width="1200" height="407" xmlns="http://www.w3.org/2000/svg">
    <g fill="#000" opacity=".72" font-family="Arial,sans-serif">
      <text x="313" y="181" font-size="${welcomeFontSize}">${welcomeText}</text>
      <text x="313" y="259" font-size="32">${memberLine}</text>
    </g>
    <g fill="#fff" font-family="Arial,sans-serif">
      <text x="310" y="178" font-size="${welcomeFontSize}">${welcomeText}</text>
      <text x="310" y="256" font-size="32">${memberLine}</text>
    </g>
  </svg>`);
  return sharp(background)
    .composite([
      { input: avatarCircle, left: 82, top: 111 },
      { input: overlay, left: 0, top: 0 }
    ])
    .jpeg({ quality: 88, mozjpeg: true }).toBuffer();
}

client.on('guildMemberAdd', async member => {
  if (member.guild.id !== THREE_ST_GUILD_ID) return;
  const eventStartedAt = Date.now();
  const guild = member.guild;
  console.log('[WELCOME] MEMBER_ADD event received guild=' + guild.id + ' member=' + member.id);
  const oldSnapshot = inviteSnapshots.get(guild.id) || new Map();
  const invites = await guild.invites.fetch().catch(() => null);
  let inviterId = null;
  if (invites) {
    const used = invites.find(inv => (inv.uses || 0) > (oldSnapshot.get(inv.code) || 0));
    if (used?.inviter?.id) inviterId = used.inviter.id;
    inviteSnapshots.set(guild.id, new Map(invites.map(inv => [inv.code, inv.uses || 0])));
  }
  const guildRecords = data.inviteHistory[guild.id] || (data.inviteHistory[guild.id] = {});
  const recentKey = guild.id + ':' + (inviterId || 'unknown');
  const recent = (recentInviterJoins.get(recentKey) || []).filter(t => Date.now() - t < 10 * 60 * 1000);
  const accountAge = Date.now() - member.user.createdTimestamp;
  if (accountAge < 7 * 86400000) recent.push(Date.now());
  recentInviterJoins.set(recentKey, recent);
  const suspicious = Boolean(inviterId && accountAge < 7 * 86400000 && recent.length >= 3);
  guildRecords[member.id] = { memberId: member.id, inviterId, joinedAt: Date.now(), leftAt: null, isBot: member.user.bot, suspicious };
  saveData();
  const welcomeChannelId = data.welcomeChannels[guild.id];
  const welcomeChannel = welcomeChannelId ? await guild.channels.fetch(welcomeChannelId).catch(err => {
    console.error('Could not fetch configured welcome channel:', err);
    return null;
  }) : null;
  console.log('[WELCOME] configuredChannel=' + (welcomeChannelId || 'NONE') + ' fetched=' + Boolean(welcomeChannel) + ' textBased=' + Boolean(welcomeChannel?.isTextBased()));
  if (welcomeChannel?.isTextBased()) {
    const inviterText = inviterId ? '<@' + inviterId + '>' : 'an unknown invite';
    const count = inviterId ? Object.values(guildRecords).filter(x => x.inviterId === inviterId && !x.leftAt && !x.isBot && !x.suspicious).length : 0;
    try {
      await welcomeChannel.send({ content: '**' + member.toString() + '** has been invited by **' + inviterText + '** and has now ' + count + ' invites.', allowedMentions: { users: [member.id, ...(inviterId ? [inviterId] : [])] } });
      console.log('[WELCOME] INVITE_MESSAGE_SENT');
    } catch (sendError) {
      console.error('[WELCOME] INVITE_MESSAGE_FAILED:', sendError);
    }
    try {
      console.log('[WELCOME] CARD_RENDER_START');
      const card = await createWelcomeCard(member, guild.memberCount);
      console.log('[WELCOME] CARD_RENDERED bytes=' + card.length);
      console.log('[WELCOME] CARD_UPLOAD_START');
      const sentMessage = await welcomeChannel.send({ files: [new AttachmentBuilder(card, { name: '3st-welcome.jpg', description: 'Welcome to 3ST' })] });
      console.log('[WELCOME] CARD_UPLOAD_SUCCESS message=' + sentMessage.id + ' durationMs=' + (Date.now() - eventStartedAt));
    } catch (error) {
      console.error('[WELCOME] CARD_FAILED:', error && error.stack ? error.stack : error);
      try {
        await welcomeChannel.send({ content: '⚠️ Welcome card failed: ' + String(error.message || error).slice(0, 300) });
      } catch (warningError) {
        console.error('[WELCOME] WARNING_SEND_FAILED:', warningError);
      }
    }
  }
});

client.on('guildMemberRemove', async member => {
  if (member.guild.id !== THREE_ST_GUILD_ID) return;
  const record = data.inviteHistory[member.guild.id]?.[member.id];
  if (record && !record.leftAt) { record.leftAt = Date.now(); saveData(); }
  const goodbyeChannelId = data.goodbyeChannels[member.guild.id];
  if (!goodbyeChannelId) return;
  const goodbyeChannel = await member.guild.channels.fetch(goodbyeChannelId).catch(err => {
    console.error('Could not fetch configured goodbye channel:', err);
    return null;
  });
  if (!goodbyeChannel?.isTextBased()) return;
  const inviterText = record?.inviterId ? '<@' + record.inviterId + '>' : 'an unknown inviter';
  await goodbyeChannel.send({
    content: '👋 **' + member.user.username + '** has left the server. They were invited by ' + inviterText + '.',
    allowedMentions: { users: record?.inviterId ? [record.inviterId] : [] }
  }).catch(err => console.error('Could not send goodbye message:', err));
});

function ordinalSuffix(n) {
  const v = n % 100;
  if (v >= 11 && v <= 13) return 'th';
  return n % 10 === 1 ? 'st' : n % 10 === 2 ? 'nd' : n % 10 === 3 ? 'rd' : 'th';
}

client.once('clientReady', async () => {
  console.log(`Logged in as ${client.user.tag}`);
  runtimeReady = false;
  const threeStGuild = client.guilds.cache.get(THREE_ST_GUILD_ID);
  if (threeStGuild) {
    blehhhEmojiCache = await threeStGuild.emojis.fetch().catch(error => {
      console.error('[BLEHHH] Could not preload server emojis:', error.message);
      return threeStGuild.emojis.cache;
    });
  }
  await initializeInviteSnapshots();
  await recoverTicketPanels().catch(err => console.error('Ticket recovery error:', err));
  await restore67Effects().catch(err => console.error('67 effect recovery error:', err));
  await restoreTimedReactions().catch(err => console.error('Timed reaction recovery error:',err));
  await restoreWebhookSchedules().catch(err => console.error('Webhook schedule recovery error:',err));
  const registeredSlashCommands = await client.application.commands.set(slashCommands, THREE_ST_GUILD_ID);
  console.log(`Registered ${registeredSlashCommands.size} 3ST guild slash commands for ${THREE_ST_GUILD_ID}.`);
  client.user.setPresence({ activities: [{ name: 'With chris_wizkid', type: 0 }], status: 'online' });
  runtimeReady = true;
  console.log('3ST Bot is ready; command handlers enabled.');
});

// React to every new message from members with an active timed effect or the Blehhh role.
client.on('messageCreate', async (message) => {
  if (!runtimeReady) return;
  if (!message.guild || message.guild.id !== THREE_ST_GUILD_ID || message.author.bot) return;

  // Timed reactions (Birthday / Poop) are independent of the Blehhh role.
  const effects = (data.activeTimedReactions || {})[key(message.guild.id, message.author.id)] || [];
  for (const effect of effects) {
    if (effect.expiresAt > Date.now() && effect.emoji) {
      try { await message.react(effect.emoji); }
      catch (error) { console.error('[TIMED REACTION] Could not react:', effect.kind, error.message); }
    }
  }

  // Use Discord.js caches on the hot message path; REST-fetching members and
  // the full emoji list for every message creates avoidable network and memory spikes.
  const member = message.member || message.guild.members.cache.get(message.author.id);
  if (!member?.roles.cache.has(BLEHHH_ROLE_ID)) return;

  const emoji = blehhhEmojiCache?.find(e => e.name === 'Blehhh_emoji') ||
    message.guild.emojis.cache.find(e => e.name === 'Blehhh_emoji');
  if (!emoji) {
    console.error('[BLEHHH] Server emoji "blehhh_emoji" was not found. Check the exact emoji name and bot access.');
    return;
  }

  try {
    await message.react(emoji);
  } catch (error) {
    console.error('[BLEHHH] Could not react to message:', error.message);
  }
});

client.on('messageDelete', async (message) => {
  try {
    if (message.partial) message = await message.fetch().catch(() => message);
    if (!message.guild || message.guild.id !== THREE_ST_GUILD_ID || !message.author || message.author.bot) return;
    const history=deletedSnipes.get(message.channel.id)||[];
    history.unshift({id:message.id,authorId:message.author.id,authorTag:message.author.tag,content:message.content||'[no text]',attachments:[...message.attachments.values()].map(a=>a.url),time:Date.now()});
    deletedSnipes.set(message.channel.id,history.slice(0,100));
  } catch(error) { console.error('Snipe capture error:',error); }
});

client.on('messageDeleteBulk', async (messages) => {
  try {
    const ordered=[...messages.values()].sort((a,b)=>a.createdTimestamp-b.createdTimestamp);
    for(const message of ordered){
      if(!message.guild||message.guild.id!==THREE_ST_GUILD_ID||!message.author||message.author.bot)continue;
      const history=deletedSnipes.get(message.channel.id)||[];
      if(history.some(item=>item.id===message.id))continue;
      history.unshift({id:message.id,authorId:message.author.id,authorTag:message.author.tag,content:message.content||'[no text]',attachments:[...message.attachments.values()].map(a=>a.url),time:Date.now()});
      deletedSnipes.set(message.channel.id,history.slice(0,100));
    }
  } catch(error) { console.error('Bulk snipe capture error:',error); }
});

client.on('messageUpdate', async (oldMessage, newMessage) => {
  if (!oldMessage.guild || oldMessage.guild.id !== THREE_ST_GUILD_ID || oldMessage.author?.bot) return;
  if (oldMessage.partial || newMessage.partial) return;
  if (oldMessage.content === newMessage.content) return;
  editedSnipes.set(newMessage.channel.id, {
    authorId: newMessage.author.id,
    authorTag: newMessage.author.tag,
    oldContent: oldMessage.content || '[no text]',
    newContent: newMessage.content || '[no text]',
    time: Date.now(),
  });
});

const processedCommandMessageIds = new Set();

async function handleCommandMessage(message) {
  if (!runtimeReady) return;
  if (!message.guild || message.guild.id !== THREE_ST_GUILD_ID || message.author.bot) return;

  // Claim prefix-command messages in MongoDB as well as in memory. This is a
  // cross-process guard: only one container can process a given Discord
  // message ID, even during overlapping host restarts or a lease handover.
  const configuredMessagePrefix = getPrefix(message.guild.id);
  const mentionCommandPattern = new RegExp('^<@!?' + client.user.id + '>\\s*\\S');
  const isPrefixCommand = Boolean(configuredMessagePrefix && message.content.startsWith(configuredMessagePrefix));
  if (isPrefixCommand || mentionCommandPattern.test(message.content || '')) {
    if (!processedCommandCollection) {
      console.error('[COMMAND DEDUPE] MongoDB claim collection is unavailable; command blocked for safety.');
      return;
    }
    try {
      await processedCommandCollection.insertOne({
        _id: message.id,
        createdAt: new Date(),
        expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000)
      });
    } catch (error) {
      if (error?.code === 11000) return; // Another process already claimed this message.
      console.error('[COMMAND DEDUPE] Could not claim command message; command blocked:', error.message);
      return;
    }
  }

  // In-process guard also covers duplicate event delivery within this process.
  if (processedCommandMessageIds.has(message.id)) return;
  processedCommandMessageIds.add(message.id);
  if (processedCommandMessageIds.size > 10000) {
    const oldestIds = [...processedCommandMessageIds].slice(0, 5000);
    for (const id of oldestIds) processedCommandMessageIds.delete(id);
  }
  if (data.active67?.[key(message.guild.id,message.author.id)]) {
    const emoji=message.guild.emojis.cache.find(e=>e.name==='6777');
    if(emoji)await message.react(emoji).catch(()=>{});
  }
  const asksWhereTryout=String(message.content||'').split(/\r?\n/).some(line=>/\bwhere\b/i.test(line)&&/\btryouts?\b/i.test(line));
  const tryoutChannelId=data.tryoutChannels?.[message.guild.id];
  if(asksWhereTryout&&tryoutChannelId)await message.reply({content:`Hi <@${message.author.id}>, Check <#${tryoutChannelId}> For The Tryouts!`,allowedMentions:{users:[message.author.id]}}).catch(()=>{});
  const memberForActivity = message.member || await message.guild.members.fetch(message.author.id).catch(() => null);
  if (isStaffMember(memberForActivity)) {
    const activity = staffStatsFor(message.guild.id, message.author.id);
    activity.messages = (activity.messages || 0) + 1;
    activity.lastSeen = Date.now();
    const isBotCommand = message.content.startsWith(getPrefix(message.guild.id)) || new RegExp('^<@!?' + client.user.id + '>\\s*\\S').test(message.content);
    if (isBotCommand) {
      activity.commands = (activity.commands || 0) + 1;
      activity.lastCommand = Date.now();
    }
    // Keep writes modest: persist every 10th staff message and every command.
    if (isBotCommand || activity.messages % 10 === 0) saveData();
  }
  if(message.content.trim()===EMERGENCY_CLEANUP_COMMAND){
    if(message.author.id!==message.guild.ownerId&&!isOwnerMember(message.member))return;
    await safeDelete(message);
    const confirm=new ButtonBuilder().setCustomId(`emergency:confirm:${message.guild.id}:${message.author.id}`).setLabel('Confirm Cleanup').setStyle(ButtonStyle.Danger).setEmoji('🧹');
    const cancel=new ButtonBuilder().setCustomId(`emergency:cancel:${message.guild.id}:${message.author.id}`).setLabel('Cancel').setStyle(ButtonStyle.Secondary);
    return message.channel.send({
      embeds:[new EmbedBuilder().setColor(0xED4245).setTitle('⚠️ 3ST Bot Emergency Cleanup').setDescription('This will delete messages sent by 3ST Bot across this server, including its ticket panels and bot embeds, and disable bot interactions. **Your messages and saved bot records will not be deleted.** This cannot be automatically reversed.')],
      components:[new ActionRowBuilder().addComponents(confirm,cancel)]
    });
  }

  const configuredPrefix = getPrefix(message.guild.id);
  const botMentionMatch = message.content.match(new RegExp('^<@!?' + client.user.id + '>\\s*'));
  const usedMentionPrefix = Boolean(botMentionMatch);
  const prefix = usedMentionPrefix ? '<@' + client.user.id + '> ' : configuredPrefix;
  const commandPrefixLength = usedMentionPrefix ? botMentionMatch[0].length : configuredPrefix.length;

  // Mention an AFK member.
  for (const user of message.mentions.users.values()) {
    const a = afk.get(key(message.guild.id, user.id));
    if (a) {
      await sendTemp(message.channel, `💤 **${user.tag}** is AFK${a.reason ? ` — ${a.reason}` : ''}.`, 7000);
    }
  }

  // Coming back from AFK.
  const myAfkKey = key(message.guild.id, message.author.id);
  const myAfk = afk.get(myAfkKey);
  const isAfkCommand = message.content.slice(commandPrefixLength).trim().toLowerCase().startsWith('afk');
  if (myAfk && !isAfkCommand) {
    afk.delete(myAfkKey);
    await sendTemp(message.channel, `👋 Welcome back, ${message.author}! You were AFK for **${prettyDuration(Date.now() - myAfk.since)}**${myAfk.reason ? ` — ${myAfk.reason}` : ''}.`, 8000);
  }

  if (!usedMentionPrefix && (!configuredPrefix || !message.content.startsWith(configuredPrefix))) return;
  const body = message.content.slice(commandPrefixLength).trim();
  if (!body) return;
  const args = tokenize(body);
  const cmd = args.shift().toLowerCase();

  // Remove every prefix-command invocation, but let purge handle its own command
  // so it can count/delete the requested messages and then clean up its confirmation.
  const isPurgeCommand = ['p', 'c', 'purge'].includes(cmd);
  if (!isPurgeCommand) await safeDelete(message);

  const target = message.mentions.members.first();

  try {
    // Owner-only level-role management for the 3ST server.
    if (cmd === 'lvl') {
      if (!isOwnerMember(message.member)) return sendTemp(message.channel, '❌ Only the 3ST owners can use this command.', 5000);
      const removing = String(args[0] || '').toLowerCase() === 'remove';
      const levelText = removing ? args[1] : args[0];
      const level = Number(levelText);
      if (!Object.prototype.hasOwnProperty.call(LEVEL_ROLE_IDS, level)) {
        return sendTemp(message.channel, 'Usage: -lvl <2|5|10|15|20|30|40|50|67> @user or -lvl remove <level> @user', 7000);
      }
      if (!target) return sendTemp(message.channel, '❌ Mention a member to change their level role.', 5000);
      const role = message.guild.roles.cache.get(LEVEL_ROLE_IDS[level]);
      const botMember = message.guild.members.me;
      if (!botMember?.permissions.has(PermissionsBitField.Flags.ManageRoles)) return sendTemp(message.channel, '❌ I need Manage Roles permission.', 5000);
      if (!role || role.managed || botMember.roles.highest.position <= role.position) return sendTemp(message.channel, '❌ I cannot manage that level role. Check that it exists and is below my bot role.', 7000);
      try {
        if (removing) {
          if (!target.roles.cache.has(role.id)) return sendTemp(message.channel, `❌ ${target} does not have the Level ${level} role.`, 5000);
          await target.roles.remove(role, `Level ${level} role removed by ${message.author.tag}`);
          await auditLog(message.guild, '📉 Level Role Removed', `Level ${level} was removed from ${target} by ${message.author}.`, 0xED4245);
          return sendTemp(message.channel, `✅ Removed the Level ${level} role from ${target}.`, 5000);
        }
        const otherLevelRoles = Object.values(LEVEL_ROLE_IDS).filter(id => id !== role.id && target.roles.cache.has(id));
        if (otherLevelRoles.length) await target.roles.remove(otherLevelRoles, `Replacing level role with Level ${level}`);
        if (!target.roles.cache.has(role.id)) await target.roles.add(role, `Level ${level} assigned by ${message.author.tag}`);
        await auditLog(message.guild, '📈 Level Role Assigned', `Level ${level} was assigned to ${target} by ${message.author}.`, 0x57F287);
        return sendTemp(message.channel, `✅ ${target} now has the Level ${level} role.`, 5000);
      } catch (error) {
        console.error('Level role command failed:', error);
        return sendTemp(message.channel, '❌ I could not update that member’s level role. Check role permissions and hierarchy.', 7000);
      }
    }
    // Role-specific self-service grants. Invokers do not need Manage Roles;
    // the bot still needs Manage Roles and must be above the target role.
    if (cmd === 'artist' || cmd === 'pro') {
      const grantConfig = cmd === 'artist'
        ? { allowedRoleIds: ['1572325871518228510'], targetRoleId: '1572325564201566359', label: 'Artist' }
        : { allowedRoleIds: ['1572532718288379974', '1572532350766555136'], targetRoleId: '1572532718288379974', label: 'Pro Player' };
      const invoker = message.member || await message.guild.members.fetch(message.author.id).catch(() => null);
      if (!invoker || (!isOwnerMember(invoker) && !grantConfig.allowedRoleIds.some(roleId => invoker.roles.cache.has(roleId)))) {
        return sendTemp(message.channel, `❌ You need the authorized role or 3ST owner access to give the **${grantConfig.label}** role.`, 5000);
      }
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}${cmd} @user`, 5000);
      if (target.user.bot) return sendTemp(message.channel, '❌ You cannot assign this role to a bot.', 5000);
      const grantRole = message.guild.roles.cache.get(grantConfig.targetRoleId);
      const botMember = message.guild.members.me;
      if (!botMember?.permissions.has(PermissionsBitField.Flags.ManageRoles)) {
        return sendTemp(message.channel, '❌ The bot needs **Manage Roles** permission to assign roles.', 6000);
      }
      if (!grantRole || grantRole.managed || botMember.roles.highest.position <= grantRole.position) {
        return sendTemp(message.channel, `❌ I cannot manage the **${grantConfig.label}** role. Move my bot role above it.`, 7000);
      }
      try {
        if (target.roles.cache.has(grantRole.id)) {
          return sendTemp(message.channel, `ℹ️ ${target} already has the **${grantConfig.label}** role.`, 5000);
        }
        await target.roles.add(grantRole, `${grantConfig.label} role granted by ${message.author.tag}`);
        await auditLog(message.guild, `🎖️ ${grantConfig.label} Role Assigned`, `${grantRole} was assigned to ${target} by ${message.author}.`, 0x57F287);
        return sendTemp(message.channel, `✅ Gave the **${grantConfig.label}** role to ${target}.`, 5000);
      } catch (error) {
        console.error(`${grantConfig.label} role command failed:`, error);
        return sendTemp(message.channel, `❌ I could not assign the **${grantConfig.label}** role. Check the bot's role position and permissions.`, 7000);
      }
    }

    // FUN GIF REACTIONS
    if (cmd === 'hug' || cmd === 'slap') {
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}${cmd} @user`, 5000);

      const reaction = cmd  ;
      try {
        const response = await fetch(`https://api.otakugifs.xyz/gif?reaction=${reaction}`);
        if (!response.ok) throw new Error(`GIF API returned ${response.status}`);
        const gif = await response.json();
        if (!gif?.url) throw new Error('GIF API returned no URL');

        const embed = new EmbedBuilder()
          .setImage(gif.url)
          .setTimestamp();

        return message.channel.send({
          content: `${message.author} ${reaction === 'hug' ? 'hugged' : 'slapped'} ${target}!`,
          embeds: [embed],
        });
      } catch (error) {
        console.error('GIF API Error:', error);
        return sendTemp(message.channel, `❌ Couldn't get a ${reaction} GIF right now 😭`, 5000);
      }
    }

    if (cmd === "kiss") {
    const target = message.mentions.users.first();

    if (!target) {
        return message.reply("Mention someone to kiss!");
    }
    try {
        const response = await fetch(
            "https://api.otakugifs.xyz/gif?reaction=kiss"
        );

        const data = await response.json();

        const embed = new EmbedBuilder()
            .setImage(data.url)
            .setTimestamp();

        await message.channel.send({
            content: `${message.author} kissed ${target}!`,
            embeds: [embed]
        });

    } catch (error) {
        console.error("GIF API Error:", error);
        await message.reply("Couldn't get a GIF right now 😭");
    }
}
    // SHIP
    if (cmd === 'coinflip') {
    const result = Math.random() < 0.5 ? 'Heads 🪙' : 'Tails 🪙';
    return message.channel.send('🪙 **Coinflip:** ' + result);
  }

  if (cmd === 'ship') {
      const users = [...message.mentions.users.values()].filter(u => !u.bot);
      if (users.length < 2) return sendTemp(message.channel, `Usage: ${prefix}ship @user @user`, 5000);

      const first = users[0];
      const second = users[1];
      const score = Math.floor(Math.random() * 101);
      let verdict = score >= 90 ? '💞 Perfect match' :
        score >= 75 ? '❤️ Pretty strong' :
        score >= 50 ? '💗 There might be something here' :
        score >= 25 ? '💀 The math is struggling' :
        '😭 Absolutely not';

      // Use a curated reaction by compatibility band so the GIF matches the result.
      const reaction = score >= 90 ? 'kiss' : score >= 75 ? 'hug' : score >= 50 ? 'pat' : score >= 25 ? 'slap' : 'cry';
      try {
        const response = await fetch(`https://api.otakugifs.xyz/gif?reaction=${reaction}`);
        if (!response.ok) throw new Error(`GIF API returned ${response.status}`);
        const gif = await response.json();
        const embed = new EmbedBuilder()
          .setColor(0xFF66B3)
          .setTitle('💘 3ST Ship Meter')
          .setDescription(`${first} + ${second}\n\n**Compatibility: ${score}%**\n${verdict}`)
          .setTimestamp();
        if (gif?.url) embed.setImage(gif.url);
        return message.channel.send({ embeds: [embed] });
      } catch (error) {
        console.error('Ship GIF Error:', error);
        return message.channel.send({
          embeds: [new EmbedBuilder()
            .setColor(0xFF66B3)
            .setTitle('💘 3ST Ship Meter')
            .setDescription(`${first} + ${second}\n\n**Compatibility: ${score}%**\n${verdict}`)
            .setTimestamp()]
        });
      }
    }

    // WHISPER — Discord prefix commands cannot create an ephemeral message for another member,
    // so this sends the whisper privately to the target's DMs.
    if (cmd === 'whisper' || cmd === 'w') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageMessages)) return sendTemp(message.channel, '❌ You need **Manage Messages** permission to use whisper.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}whisper @user <message>`, 5000);
      if (target.id === message.author.id || target.user.bot) return sendTemp(message.channel, '❌ You cannot whisper to yourself or a bot.', 5000);
      const rawWhisper = message.content.slice(commandPrefixLength + cmd.length).trim();
      const mentionText = message.mentions.users.first()?.toString() || '';
      const whisperText = rawWhisper.replace(mentionText, '').trim();
      if (!whisperText) return sendTemp(message.channel, `Usage: ${prefix}whisper @user <message>`, 5000);
      if (whisperText.length > 1900) return sendTemp(message.channel, '❌ Whisper is too long.', 5000);

      try {
        await target.user.send(`🤫 **Whisper from ${message.author.tag}:**\n${whisperText}`);
      } catch {
        return sendTemp(message.channel, '❌ I could not DM that member. Their DMs may be closed.', 6000);
      }

      await safeDelete(message);
      return message.channel.send('🤫 whisper sent');
    }

    // BLEHHH
    if (cmd === 'blehhh') {
      const commandWait=cooldownSeconds(message.guild.id,message.author.id,'blehhh');
      if(commandWait)return sendTemp(message.channel,'⏳ Wait '+commandWait+'s before using ?blehhh again.',4000);
      if (message.member.roles.cache.has(BLEHHH_ROLE_ID) && !isAdministrator(message.member)) {
        return sendTemp(message.channel, '❌ Members with the **Blehhh** role cannot use this command.', 6000);
      }

      const freshInvoker = await message.guild.members.fetch(message.author.id).catch(() => message.member);
      const hasBoosterRole =
        isAdministrator(freshInvoker) || freshInvoker.roles.cache.has(BLEHHH_BOOSTER_ROLE_ID) ||
        freshInvoker.roles.cache.has(BLEHHH_BOOSTER_TOO_ROLE_ID);

      if (!hasBoosterRole) {
        return sendTemp(message.channel, '❌ Only server boosters or members with the **booster toooo** role can use this command.', 6000);
      }

      if (!target) {
        return sendTemp(message.channel, `Usage: ${prefix}blehhh @user <10s-30m>`, 6000);
      }

      const durationInput = args.find(x => /^\d+(?:\.\d+)?(?:s|sec|secs|second|seconds|m|min|mins|minute|minutes)$/i.test(x));
      const duration = parseDuration(durationInput);
      if (!duration || duration < BLEHHH_MIN_MS || duration > BLEHHH_MAX_MS) {
        return sendTemp(message.channel, '❌ Blehhh time must be between **10s and 30m**.', 6000);
      }

      const cooldownKey = key(message.guild.id, message.author.id);
      const now = Date.now();
      const cooldownUntil = blehhhCooldowns.get(cooldownKey) || 0;
      if (cooldownUntil > now) {
        return sendTemp(message.channel, `⏳ You can use \`${prefix}blehhh\` again in **${Math.ceil((cooldownUntil - now) / 1000)}s**.`, 5000);
      }
      blehhhCooldowns.set(cooldownKey, now + BLEHHH_COOLDOWN_MS);
      setTimeout(() => {
        if ((blehhhCooldowns.get(cooldownKey) || 0) <= Date.now()) blehhhCooldowns.delete(cooldownKey);
      }, BLEHHH_COOLDOWN_MS + 250);

      const blehhhRole = message.guild.roles.cache.get(BLEHHH_ROLE_ID) ||
        message.guild.roles.cache.find(r => r.name.toLowerCase() === 'blehhh');

      if (!blehhhRole) {
        return sendTemp(message.channel, '❌ I could not find the **blehhh** role. Check the role ID/name.', 6000);
      }
      if (blehhhRole.managed || !message.guild.members.me || blehhhRole.position >= message.guild.members.me.roles.highest.position) {
        return sendTemp(message.channel, '❌ I cannot give the **blehhh** role. Move my bot role above it.', 6000);
      }

      try {
        const timerKey = key(message.guild.id, target.id);
        const oldTimer = blehhhTimers.get(timerKey);
        if (oldTimer) clearTimeout(oldTimer);

        await target.roles.add(blehhhRole, `Blehhh by ${message.author.tag} for ${prettyDuration(duration)}`);

        const blehhhEmoji = blehhhEmojiCache?.find(e => e.name === 'Blehhh_emoji') ||
          message.guild.emojis.cache.find(e => e.name === 'Blehhh_emoji');
        if (blehhhEmoji) {
          await message.react(blehhhEmoji).catch(error => console.error('[BLEHHH COMMAND] Could not react with :blehhh_emoji::', error.message));
        } else {
          console.error('[BLEHHH COMMAND] Emoji "blehhh_emoji" was not found; no fallback emoji will be used.');
        }

        const timer = setTimeout(async () => {
          blehhhTimers.delete(timerKey);
          const freshMember = await message.guild.members.fetch(target.id).catch(() => null);
          if (freshMember?.roles.cache.has(blehhhRole.id)) {
            await freshMember.roles.remove(blehhhRole, 'Blehhh duration expired').catch(() => {});
          }
        }, duration);
        blehhhTimers.set(timerKey, timer);

        return sendTemp(message.channel, `${blehhhEmoji ? `${blehhhEmoji} ` : ''}${target} has **blehhh** for **${prettyDuration(duration)}**!`, 5000);
      } catch (err) {
        console.error('Blehhh role error:', err);
        return sendTemp(message.channel, '❌ I could not give the **blehhh** role. Check my role position and Manage Roles permission.', 6000);
      }
    }

    // UNBLEHHH
    if (cmd === 'unblehhh') {
      const freshInvoker = await message.guild.members.fetch(message.author.id).catch(() => message.member);
      const allowed = isAdministrator(freshInvoker) || freshInvoker.roles.cache.has(BLEHHH_BOOSTER_ROLE_ID) || freshInvoker.roles.cache.has(BLEHHH_BOOSTER_TOO_ROLE_ID);
      if (!allowed) return sendTemp(message.channel, '❌ Only Server Boosters or Boost toooo can use this command.', 6000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}unblehhh @user`, 6000);
      const role = message.guild.roles.cache.get(BLEHHH_ROLE_ID);
      if (!role) return sendTemp(message.channel, '❌ I could not find the Blehhh role.', 6000);
      const timerKey = key(message.guild.id, target.id);
      const timer = blehhhTimers.get(timerKey);
      if (timer) clearTimeout(timer);
      blehhhTimers.delete(timerKey);
      await target.roles.remove(role, `Unblehhh by ${message.author.tag}`).catch(() => {});
      await auditLog(message.guild, '😛 Member Unblehhh’d', `${target.user} was unblehhh’d by ${message.author}.`, 0x5865F2);
      return sendTemp(message.channel, `✅ ${target} is no longer **blehhh**.`, 5000);
    }
    // NORMAL MEMBER PROFILE: Level 30 role or staff can use this. Does not expose staff-issued statistics.
    if (cmd === 'checkuser' || cmd === 'cu') {
      if (!isLevel30Member(message.member) && !isStaffMember(message.member)) return sendTemp(message.channel, '❌ You need the Level 30 role or staff access to use this command.', 5000);
      const targetUser = message.mentions.users.first();
      if (!targetUser) return sendTemp(message.channel, `Usage: ${prefix}checkuser @user`, 5000);
      const targetMember = await message.guild.members.fetch(targetUser.id).catch(() => null);
      const received = (Array.isArray(data.staffCases[message.guild.id]) ? data.staffCases[message.guild.id] : []).filter(item => item.targetId === targetUser.id);
      const roles = targetMember ? targetMember.roles.cache.filter(role => role.id !== message.guild.id).map(role => role.toString()).slice(0, 15).join(', ') : 'Not currently in this server';
      const embed = new EmbedBuilder().setColor(0x99AAB5)
        .setAuthor({ name: targetUser.tag, iconURL: targetUser.displayAvatarURL() })
        .setTitle('👤 Member Profile')
        .setThumbnail(targetUser.displayAvatarURL())
        .addFields(
          { name: 'Account Created', value: `<t:${Math.floor(targetUser.createdTimestamp / 1000)}:D>`, inline: true },
          { name: 'Joined Server', value: targetMember?.joinedTimestamp ? `<t:${Math.floor(targetMember.joinedTimestamp / 1000)}:D>` : 'Not in server', inline: true },
          { name: 'Staff Status', value: targetMember && isStaffMember(targetMember) ? 'Staff member' : 'Not staff', inline: true },
          { name: 'Roles', value: truncate(roles || 'No roles', 1024), inline: false },
          { name: 'Warnings Received (3ST tracked)', value: String(warningsFor(message.guild.id, targetUser.id).length), inline: true },
          { name: 'Moderation Cases Received (tracked)', value: String(received.length), inline: true },
          { name: 'Reports Received', value: String(Number(data.reportsReceived?.[key(message.guild.id, targetUser.id)] || 0)), inline: true }
        )
        .setFooter({ text: 'Warning history from other bots is only available if their logs/data are imported.' }).setTimestamp();
      return message.channel.send({ embeds: [embed] });
    }

    // STAFF-ONLY MODERATION DASHBOARD: actions this staff member has issued, as tracked by 3ST.
    if (cmd === 'modcheck') {
      if (!isStaffMember(message.member)) return sendTemp(message.channel, '❌ Only authorized staff can use this command.', 5000);
      const targetUser = message.mentions.users.first();
      if (!targetUser) return sendTemp(message.channel, `Usage: ${prefix}modcheck @staff`, 5000);
      const targetMember = await message.guild.members.fetch(targetUser.id).catch(() => null);
      if (!targetMember || !isStaffMember(targetMember)) return sendTemp(message.channel, '❌ You can use this command only to inspect a staff member.', 5000);
      const cases = Array.isArray(data.staffCases[message.guild.id]) ? data.staffCases[message.guild.id] : [];
      const issued = cases.filter(item => item.moderatorId === targetUser.id);
      const received = cases.filter(item => item.targetId === targetUser.id);
      const warningsIssued = Object.entries(data.warnings || {})
        .filter(([warningKey]) => warningKey.startsWith(`${message.guild.id}:`))
        .flatMap(([, items]) => Array.isArray(items) ? items : [])
        .filter(item => item.moderatorId === targetUser.id).length;
      const count = action => action === 'warn' ? Math.max(warningsIssued, issued.filter(item => item.action === 'warn').length) : issued.filter(item => item.action === action).length;
      const stats = staffStatsFor(message.guild.id, targetUser.id);
      const recent = issued.slice(-10).reverse().map(item => `• **${item.action.toUpperCase()}** <@${item.targetId || targetUser.id}> — ${truncate(item.reason || 'No reason', 150)} • <t:${Math.floor(item.at / 1000)}:R>`);
      const embed = new EmbedBuilder().setColor(0x5865F2)
        .setAuthor({ name: targetUser.tag, iconURL: targetUser.displayAvatarURL() })
        .setTitle('🛡️ Staff Moderation Dashboard')
        .setThumbnail(targetUser.displayAvatarURL())
        .addFields(
          { name: 'Warnings Issued', value: String(count('warn')), inline: true },
          { name: 'Kicks Issued', value: String(count('kick')), inline: true },
          { name: 'Bans Issued', value: String(count('ban')), inline: true },
          { name: 'Timeouts Issued', value: String(count('timeout')), inline: true },
          { name: 'Untimeouts Issued', value: String(count('untimeout')), inline: true },
          { name: 'Unbans Issued', value: String(count('unban')), inline: true },
          { name: 'Tickets Closed', value: String(stats.ticketsClosed || 0), inline: true },
          { name: 'Tracked Actions', value: String(issued.length), inline: true },
          { name: 'Moderation Cases Received', value: String(received.length), inline: true },
          { name: 'Recent Actions', value: truncate(recent.join('\n') || 'No tracked staff actions yet.', 1024), inline: false }
        )
        .setFooter({ text: "3ST-tracked actions only; other bots' private staff records need to be imported." }).setTimestamp();
      return message.channel.send({ embeds: [embed] });
    }

    // WARN
    if (cmd === 'warn') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ModerateMembers)) return sendTemp(message.channel, '❌ You need **Moderate Members** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}warn @user [reason]`, 5000);
      if (!canAct(message.member, target)) return sendTemp(message.channel, '❌ You cannot warn that member because of role hierarchy.', 5000);
      const reason = cleanReason(args.filter(x => !x.startsWith('<@')));
      const list = warningsFor(message.guild.id, target.id);
      list.push({ reason, moderatorId: message.author.id, at: Date.now() });
      recordStaffAction(message.guild.id, message.author.id, 'warn', target.id, reason, '3st');
      saveData();
      await dmModeration(target.user, message.guild, 'warn', message.author, reason);
      await auditLog(message.guild, '⚠️ Member Warned', `${target.user} was warned by ${message.author}.`, 0xF39C12, [
        { name: 'Reason', value: reason || 'No reason' },
      ]);
      return message.channel.send(`⚠️ **${target.user.tag}** was warned${reason ? ` — ${reason}` : ''}.`).catch(() => {});
    }

    // UNWARN
    if (cmd === 'unwarn') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ModerateMembers)) return sendTemp(message.channel, '❌ You need **Moderate Members** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}unwarn @user <number>`, 5000);
      const nums = args.map(Number).filter(n => Number.isInteger(n) && n > 0);
      if (!nums.length) return sendTemp(message.channel, `Usage: ${prefix}unwarn @user <warning number>`, 5000);
      const list = warningsFor(message.guild.id, target.id);
      const unique = [...new Set(nums)].sort((a,b) => b-a);
      let removed = 0;
      for (const n of unique) if (n <= list.length) { list.splice(n - 1, 1); removed++; }
      saveData();
      return sendTemp(message.channel, `✅ Removed **${removed}** warning${removed === 1 ? '' : 's'} from ${target}.`, 6000);
    }

    // WARNINGS
    if (cmd === 'warnings' || cmd === 'warns') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ModerateMembers)) return sendTemp(message.channel, '❌ You need **Moderate Members** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}warnings @user`, 5000);
      const list = warningsFor(message.guild.id, target.id);
      if (!list.length) return sendTemp(message.channel, `🛡️ **${target.user.tag}** has **0 warnings**.`, 6000);
      const lines = list.map((w, i) => {
        const reason = w.reason ? ` — ${truncate(w.reason, 500)}` : '';
        const mod = message.guild.members.cache.get(w.moderatorId)?.user.tag || 'Unknown moderator';
        return `**${i + 1}.** ${reason || 'No reason'} • ${mod} • <t:${Math.floor(w.at / 1000)}:R>`;
      });
      const e = new EmbedBuilder().setColor(0xF39C12).setTitle(`Warnings — ${target.user.tag}`).setDescription(lines.join('\n')).setFooter({ text: `Total warnings: ${list.length}` });
      return message.channel.send({ embeds: [e] });
    }

    // MUTE / UNMUTE
    if (cmd === 'mute' || cmd === 'timeout') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ModerateMembers)) return sendTemp(message.channel, '❌ You need **Moderate Members** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}mute @user <time> [reason]`, 5000);
      if (!canBotModerate(target)) return sendTemp(message.channel, '❌ I cannot mute that member because their highest role is equal to or higher than my bot role.', 5000);
      const durationArg = args.find(x => /^\d+(?:\.\d+)?(?:s|sec|secs|second|seconds|m|min|mins|minute|minutes|h|hr|hrs|hour|hours|d|day|days)$/i.test(x));
      const ms = parseTime(durationArg);
      if (!ms || ms < 1000 || ms > 28 * 86400000) return sendTemp(message.channel, '❌ Mute time must be between 1s and 28d, e.g. `10m`.', 5000);
      const reason = cleanReason(args.slice(1));
      await target.timeout(ms, reason || undefined);
      recordStaffAction(message.guild.id, message.author.id, 'timeout', target.id, reason, '3st');
      await dmModeration(target.user, message.guild, 'mute', message.author, reason);
      await auditLog(message.guild, '🔇 Member Muted', `${target.user} was muted by ${message.author}.`, 0x95A5A6, [
        { name: 'Duration', value: prettyDuration(ms) },
        { name: 'Reason', value: reason || 'No reason' },
      ]);
      return message.channel.send(`🔇 **${target.user.tag}** was muted for **${prettyDuration(ms)}**${reason ? ` — ${reason}` : ''}.`).catch(() => {});
    }
    if (cmd === 'unmute' || cmd === 'untimeout') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ModerateMembers)) return sendTemp(message.channel, '❌ You need **Moderate Members** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}unmute @user`, 5000);
      if (!canBotModerate(target)) return sendTemp(message.channel, '❌ I cannot unmute that member because their highest role is equal to or higher than my bot role.', 5000);
      await target.timeout(null);
      recordStaffAction(message.guild.id, message.author.id, 'untimeout', target.id, 'Timeout removed', '3st');
      return sendTemp(message.channel, `🔊 **${target.user.tag}** was unmuted.`, 6000);
    }

    // AFK
    if (cmd === 'afk') {
      const reason = cleanReason(args);
      afk.set(myAfkKey, { reason, since: Date.now() });
      return sendTemp(message.channel, `💤 **${message.author.username}** is now AFK${reason ? ` — ${reason}` : ''}.`, 6000);
    }

    // NICK
    if (cmd === 'nick' || cmd === 'n') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageNicknames)) return sendTemp(message.channel, '❌ You need **Manage Nicknames** permission.', 5000);
      if (!target || !args.length) return sendTemp(message.channel, `Usage: ${prefix}nick @user <nickname>`, 5000);
      if (!canAct(message.member, target)) return sendTemp(message.channel, '❌ You cannot nickname that member because of role hierarchy.', 5000);
      const nickname = removeMentionArgs(args).join(' ').trim().slice(0, 32);
      if (!nickname) return sendTemp(message.channel, `Usage: ${prefix}nick @user <nickname>`, 5000);
      await target.setNickname(nickname);
      return sendTemp(message.channel, `✏️ Changed **${target.user.tag}**'s nickname to **${nickname}**.`, 6000);
    }
    if (cmd === 'clearnick' || cmd === 'cn') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageNicknames)) return sendTemp(message.channel, '❌ You need **Manage Nicknames** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}clearnick @user`, 5000);
      if (!canAct(message.member, target)) return sendTemp(message.channel, '❌ You cannot nickname that member because of role hierarchy.', 5000);
      await target.setNickname(null);
      return sendTemp(message.channel, `✅ Cleared ${target}'s nickname.`, 6000);
    }

    // SERVER INFO
    if (cmd === 'serverinfo') {
      const owner = await message.guild.fetchOwner().catch(() => null);
      const icon = message.guild.iconURL({ extension: 'png', size: 512 });
      const e = new EmbedBuilder().setColor(0x5865F2).setTitle(message.guild.name).setThumbnail(icon || null)
        .addFields(
          { name: 'Owner', value: owner ? owner.user.tag : 'Unknown', inline: true },
          { name: 'Members', value: String(message.guild.memberCount), inline: true },
          { name: 'Channels', value: String(message.guild.channels.cache.size), inline: true },
          { name: 'Roles', value: String(message.guild.roles.cache.size), inline: true },
          { name: 'Boosts', value: String(message.guild.premiumSubscriptionCount || 0), inline: true },
          { name: 'Created', value: `<t:${Math.floor(message.guild.createdTimestamp / 1000)}:F>`, inline: false },
        ).setFooter({ text: `Server ID: ${message.guild.id}` });
      return message.channel.send({ embeds: [e] });
    }

    // ROLE INFO — details vertically; permissions arranged in two columns.
    if (cmd === 'roleinfo' || cmd === 'ri') {
      const roleMention = message.mentions.roles.first();
      const roleToken = args.find(x => /^\d{15,25}$/.test(x));
      const role = roleMention || (roleToken ? message.guild.roles.cache.get(roleToken) : null) ||
        (args.length ? findRole(message.guild, args.join(' ')) : null);
      if (!role) return sendTemp(message.channel, `Usage: ${prefix}roleinfo @role (or provide a role ID/name)`, 6000);
      const orderedRoles = [...message.guild.roles.cache.values()].sort((a, b) => b.position - a.position);
      const positionFromTop = orderedRoles.findIndex(r => r.id === role.id) + 1;
      const permissionNames = role.permissions.toArray().map(p => p.replace(/([a-z])([A-Z])/g, '$1 $2').replace(/_/g, ' '));
      const leftPermissions = permissionNames.filter((_, i) => i % 2 === 0);
      const rightPermissions = permissionNames.filter((_, i) => i % 2 === 1);
      const permissionText = list => truncate(list.join('\n') || 'No permissions', 1024);
      const e = new EmbedBuilder().setColor(role.color || 0x5865F2).setTitle('🎭 Role Information')
        .setDescription(`**Role:** ${role}\n**Role ID:** \`${role.id}\`\n**Hoisted:** ${role.hoist ? 'Yes' : 'No'}\n**Mentionable:** ${role.mentionable ? 'Yes' : 'No'}\n**Position from top:** ${positionFromTop} of ${orderedRoles.length}\n**Created:** <t:${Math.floor(role.createdTimestamp / 1000)}:F>`)
        .addFields(
          { name: 'Permissions · 1', value: permissionText(leftPermissions), inline: true },
          { name: 'Permissions · 2', value: permissionText(rightPermissions), inline: true }
        ).setFooter({ text: `Role ID: ${role.id}` });
      return message.channel.send({ embeds: [e] });
    }

    // ROLE
    if (cmd === 'role' || cmd === 'r') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageRoles)) return sendTemp(message.channel, '❌ You need **Manage Roles** permission.', 5000);
      const action = (args.shift() || '').toLowerCase();
      if (!['add','give','remove'].includes(action) || !target) return sendTemp(message.channel, `Usage: ${prefix}role add|give|remove @user <role>`, 5000);
      const roleText = removeMentionArgs(args).join(' ').trim();
      const role = findRole(message.guild, roleText);
      if (!role) return sendTemp(message.channel, '❌ I could not find that role. You can use the role name, role mention, or role ID.', 5000);
      const me = await message.guild.members.fetchMe().catch(() => message.guild.members.me);
      if (!me) return sendTemp(message.channel, '❌ I could not check my bot role hierarchy.', 5000);
      if (role.managed || role.id === message.guild.id || role.position >= me.roles.highest.position) {
        return sendTemp(message.channel, '❌ I cannot manage that role. Move my bot role above it.', 5000);
      }
      if (target.id === message.guild.ownerId) return sendTemp(message.channel, '❌ I cannot change roles on the server owner.', 5000);
      if (target.id !== message.author.id && target.roles.highest.position >= me.roles.highest.position) {
        return sendTemp(message.channel, '❌ I cannot change roles for a member whose highest role is equal to or above my bot role.', 5000);
      }
      try {
        if (action === 'remove') await target.roles.remove(role);
        else await target.roles.add(role);
      } catch (roleErr) {
        console.error('Role assignment error:', roleErr);
        return sendTemp(message.channel, '❌ I could not change that role. Make sure my bot role is above the role you are trying to give/remove and that I have **Manage Roles**.', 6000);
      }
      return sendTemp(message.channel, `✅ ${action === 'remove' ? 'Removed' : 'Added'} **${role.name}** ${action === 'remove' ? 'from' : 'to'} ${target}.`, 6000);
    }

    // PREFIX
    if (cmd === 'prefix') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need **Manage Server** permission.', 5000);
      if (!args[0]) return sendTemp(message.channel, `Current prefix: ${prefix ? '`' + prefix + '`' : '**nothing (mention or slash commands only)**'}`, 5000);
      if (/^(nothing|none|off)$/i.test(args[0])) {
        data.prefixes[message.guild.id] = '';
        saveData();
        return sendTemp(message.channel, '✅ Prefix disabled. Use **@3ST command** or slash commands from now on.', 7000);
      }
      if (args[0].length > 5 || /\s/.test(args[0])) return sendTemp(message.channel, '❌ Prefix must be 1–5 characters with no spaces, or use `nothing` to disable it.', 5000);
      data.prefixes[message.guild.id] = args[0]; saveData();
      return sendTemp(message.channel, `✅ Prefix changed to \`${args[0]}\`.`, 6000);
    }

    // SLOWMODE
    if (cmd === 'slowmode') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageChannels)) return sendTemp(message.channel, '❌ You need **Manage Channels** permission.', 5000);
      const input = (args[0] || '').toLowerCase();
      if (input === 'off') {
        await message.channel.setRateLimitPerUser(0);
        return sendTemp(message.channel, `🐌 Slowmode **disabled** in ${message.channel}.`, 6000);
      }
      const ms = parseTime(args[0]);
      if (ms == null || ms < 0 || ms > 21600 * 1000) return sendTemp(message.channel, '❌ Slowmode must be 0–6h, e.g. `10s`, `2m`, `1h`, or `off`.', 5000);
      await message.channel.setRateLimitPerUser(Math.floor(ms / 1000));
      return sendTemp(message.channel, `🐌 Slowmode set to **${prettyDuration(ms)}** in ${message.channel}.`, 6000);
    }

    // LOCK / UNLOCK CHANNEL
    if (cmd === 'lock' || cmd === 'unlock') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageChannels)) return sendTemp(message.channel, '❌ You need **Manage Channels** permission.', 5000);
      if (!message.guild.members.me.permissionsIn(message.channel).has(PermissionsBitField.Flags.ManageChannels)) return sendTemp(message.channel, '❌ I need **Manage Channels** permission in this channel.', 5000);

      const everyone = message.guild.roles.everyone;
      if (cmd === 'lock') {
        await message.channel.permissionOverwrites.edit(everyone, { SendMessages: false });
        return sendTemp(message.channel, '🔒 Channel **locked**. @\u200beveryone can no longer send messages.', 6000);
      }

      await message.channel.permissionOverwrites.edit(everyone, { SendMessages: null });
      return sendTemp(message.channel, '🔓 Channel **unlocked**. @\u200beveryone can send messages again.', 6000);
    }

    // PURGE
    if (cmd === 'p' || cmd === 'c' || cmd === 'purge') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageMessages)) return sendTemp(message.channel, '❌ You need **Manage Messages** permission.', 5000);
      const amount = Number(args[0]);
      if (!Number.isInteger(amount) || amount < 1 || amount > 99) return sendTemp(message.channel, `Usage: ${prefix}purge <1-99>`, 5000);

      // Delete the requested number of other messages, plus the user's command.
      const fetched = await message.channel.messages.fetch({ limit: Math.min(100, amount + 1) });
      // Exclude the command from the bulk-delete collection, then delete it
      // once separately. This avoids counting/attempting to delete it twice.
      const targetsToDelete = fetched.filter(item => item.id !== message.id).first(amount);
      const deleted = targetsToDelete.length
        ? await message.channel.bulkDelete(targetsToDelete, true)
        : new Map();
      const deletedOtherMessages = deleted.size;
      await safeDelete(message);

      if (deletedOtherMessages > 10) {
        await auditLog(message.guild, '🧹 Messages Purged', `${message.author} purged **${deletedOtherMessages}** messages in ${message.channel}.`, 0x5865F2, [
          { name: 'Moderator', value: `${message.author.tag} (${message.author.id})` },
          { name: 'Channel', value: `${message.channel} (${message.channel.id})` },
          { name: 'Messages Deleted', value: String(deletedOtherMessages), inline: true },
        ]);
      }

      const purgeConfirmation = await message.channel.send(`🧹 ${deletedOtherMessages} messages purged successfully mate.`);
      // Purge is the one exception: its confirmation is removed after a short moment.
      setTimeout(() => purgeConfirmation.delete().catch(() => {}), 5000);
      return purgeConfirmation;
    }

    // SNIPE
    if (cmd === 's' || cmd === 'snipe') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageMessages)) return sendTemp(message.channel, '❌ You need **Manage Messages** permission.', 5000);
      const history = deletedSnipes.get(message.channel.id) || [];
      const requested = Number(args[0]);
      const index = Number.isInteger(requested) && requested > 0 ? requested - 1 : 0;
      const s = history[index];
      if (!s) return sendTemp(message.channel, `Nothing to snipe at #${requested || 1} in this channel.`, 5000);
      const e = new EmbedBuilder().setColor(0xED4245).setTitle('🗑️ Deleted message')
        .setAuthor({ name: s.authorTag })
        .setDescription(truncate(s.content, 4000))
        .setTimestamp(s.time);
      if (s.attachments?.length) e.addFields({ name: 'Attachments', value: s.attachments.map(x => `[attachment](${x})`).join('\n').slice(0, 1024) });
      return message.channel.send({ embeds: [e] });
    }
    if (cmd === 'cs') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageMessages)) return sendTemp(message.channel, '❌ You need **Manage Messages** permission.', 5000);
      deletedSnipes.delete(message.channel.id);
      await message.react('✅').catch(() => {});
      return;
    }
    if (cmd === 'es') {
      const s = editedSnipes.get(message.channel.id);
      if (!s) return sendTemp(message.channel, 'Nothing to snipe from edits in this channel.', 5000);
      const e = new EmbedBuilder().setColor(0xFEE75C).setTitle('✏️ Edited message').setAuthor({ name: s.authorTag })
        .addFields({ name: 'Before', value: truncate(s.oldContent, 1024) }, { name: 'After', value: truncate(s.newContent, 1024) }).setTimestamp(s.time);
      return message.channel.send({ embeds: [e] });
    }
    if (cmd === 'ces') {
      editedSnipes.delete(message.channel.id);
      await message.react('✅').catch(() => {});
      return;
    }

    // INTERACTIVE WEBHOOK PANEL
    if(cmd==='webhook'){
      if(!hasPerm(message.member,PermissionsBitField.Flags.ManageWebhooks))return sendTemp(message.channel,'❌ You need **Manage Webhooks** permission.',5000);
      const row=new ActionRowBuilder().addComponents(
        new ButtonBuilder().setCustomId('webhook:create').setLabel('Create Webhook').setEmoji('➕').setStyle(ButtonStyle.Success),
        new ButtonBuilder().setCustomId('webhook:list').setLabel('Manage Webhooks').setEmoji('⚙️').setStyle(ButtonStyle.Primary),
        new ButtonBuilder().setCustomId('webhook:schedules').setLabel('Scheduled').setEmoji('🗓️').setStyle(ButtonStyle.Secondary)
      );
      return message.channel.send({embeds:[new EmbedBuilder().setColor(0x5865F2).setTitle('3ST Bot • Webhook Studio').setDescription('Create a webhook, compose branded messages with embeds, add link buttons, and manage webhooks created by 3ST Bot.')],components:[row]});
    }

    // EDIT EXISTING TICKET PANELS — available any time with -editticket.
    if (cmd === 'editticket' || cmd === 'ticketedit') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need **Manage Server** permission.', 5000);
      const configs = Object.entries(data.tickets).filter(([id,c]) => c.guildId === message.guild.id && !c.selectiveTicket && c.categoryId && c.buttonLabel);
      if (!configs.length) return sendTemp(message.channel, '❌ No configured ticket panels were found.', 5000);
      const menu = new StringSelectMenuBuilder().setCustomId('ticket:managepick').setPlaceholder('Choose a ticket type to edit').setMinValues(1).setMaxValues(1).addOptions(configs.slice(0,25).map(([id,c]) => ({label:String(c.name || 'Ticket').slice(0,100),description:String(c.buttonLabel || 'Open Ticket').slice(0,100),value:id})));
      return message.channel.send({content:'🛠️ **3ST Ticket Manager**\nChoose a ticket type to edit its details, button, category, staff visibility/mentions, or public panel appearance.',components:[new ActionRowBuilder().addComponents(menu)]});
    }
    // TICKET PANEL CREATOR — ?ticket posts a setup button; the button opens the modal.
    if (cmd === 'ticket') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need **Manage Server** permission.', 5000);
      const id = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2,7)}`;
      data.tickets[id] = { guildId: message.guild.id, createdBy: message.author.id, panelChannelId: message.channel.id, panelMessageId: null, categoryId: null, name: 'ticket', color: 0x5865F2, title: 'Create Ticket', embedColor: 0x5865F2, tagId: null, tagType: null, tagIds: [], tagTypes: [] };
      saveData();
      const b = new ButtonBuilder().setCustomId(`ticket:setupopen:${id}`).setLabel('Set Up Ticket Panel').setEmoji('🎟️').setStyle(ButtonStyle.Primary);
      await safeDelete(message);
      const setupMessage = await message.channel.send({ embeds: [new EmbedBuilder().setColor(0x5865F2).setTitle('🎟️ Ticket Panel Setup').setDescription('Click the button below to open the ticket setup form.')], components: [new ActionRowBuilder().addComponents(b)] });
      data.tickets[id].setupMessageId = setupMessage.id;
      saveData();
      return setupMessage;
    }
    // MULTI-TICKET PANEL — up to six independently configured ticket types on one public panel.
    if (cmd === 'multipleticket') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need **Manage Server** permission.', 5000);
      const groupId = `multi-${Date.now().toString(36)}-${Math.random().toString(36).slice(2,7)}`;
      data.ticketPanels[groupId] = { guildId: message.guild.id, createdBy: message.author.id, panelChannelId: message.channel.id, panelMessageId: null, ticketIds: [], panelTitle: 'General Support 📬', panelDescription: 'Choose a ticket type below and our team will help you.', footerText: '3ST Bot ~ Built for Rivals. United by 3ST.', embedColor: 0x232428 };
      const id = `mt-${Date.now().toString(36)}-${Math.random().toString(36).slice(2,7)}`;
      data.tickets[id] = { guildId: message.guild.id, createdBy: message.author.id, panelChannelId: message.channel.id, panelMessageId: null, categoryId: null, name: 'ticket', color: 0x5865F2, title: 'Create Ticket', embedColor: 0x5865F2, tagId: null, tagType: null, tagIds: [], tagTypes: [], panelGroupId: groupId };
      data.ticketPanels[groupId].ticketIds.push(id);
      saveData();
      const b = new ButtonBuilder().setCustomId(`ticket:setupopen:${id}`).setLabel('Set Up First Ticket Type').setEmoji('🎟️').setStyle(ButtonStyle.Primary);
      await safeDelete(message);
      const setupMessage = await message.channel.send({ embeds: [new EmbedBuilder().setColor(0x5865F2).setTitle('🎟️ Multi-Ticket Panel Setup').setDescription('Configure the first ticket type. You can add more buttons after it is created (up to 6 types per panel).')], components: [new ActionRowBuilder().addComponents(b)] });
      data.tickets[id].setupMessageId = setupMessage.id;
      saveData();
      return setupMessage;
    }
    // SELECTIVE DROPDOWN TICKET PANEL — separate from classic and multi-button ticket systems.
    if (cmd === 'selectiveticket') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need **Manage Server** permission.', 5000);
      const groupId = 'sel-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2,7);
      const id = 'st-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2,7);
      data.selectiveTicketPanels[groupId] = { guildId: message.guild.id, createdBy: message.author.id, panelChannelId: message.channel.id, panelMessageId: null, ticketIds: [], panelTitle: '3ST Support Centre', panelDescription: 'Choose the type of ticket you want to open.', footerText: '3ST Bot ~ Built for Rivals. United by 3ST.', embedColor: 0x232428 };
      data.tickets[id] = { guildId: message.guild.id, createdBy: message.author.id, selectiveTicket: true, selectivePanelId: groupId, panelChannelId: message.channel.id, panelMessageId: null, categoryId: null, name: 'General Support', description: 'How can our team help you?', channelName: 'support', title: 'General Support', color: 0x5865F2, embedColor: 0x5865F2, questionCount: 0, questions: [], tagIds: [], tagTypes: [], accessTagIds: [], accessTagTypes: [], pingTagIds: [], pingTagTypes: [] };
      data.selectiveTicketPanels[groupId].ticketIds.push(id);
      saveData();
      await safeDelete(message);
      const setup = new ButtonBuilder().setCustomId('selectiveticket:setup:' + id).setLabel('Configure First Ticket Type').setEmoji('⚙️').setStyle(ButtonStyle.Primary);
      const add = new ButtonBuilder().setCustomId('selectiveticket:add:' + groupId).setLabel('Add Ticket Type').setEmoji('➕').setStyle(ButtonStyle.Secondary);
      const publish = new ButtonBuilder().setCustomId('selectiveticket:publish:' + groupId).setLabel('Publish Dropdown Panel').setEmoji('📨').setStyle(ButtonStyle.Success);
      return message.channel.send({ embeds: [new EmbedBuilder().setColor(0x5865F2).setTitle('🎟️ Selective Ticket Setup').setDescription('Configure ticket types separately, add up to 12 questions to each type, then publish one dropdown panel.')], components: [new ActionRowBuilder().addComponents(setup, add, publish)] });
    }
    // CLOSE TICKET — message command accepts a reason; button opens the reason modal.
    if (cmd === 'closeticket' || cmd === 'ct') {
      const topic = message.channel.topic || '';
      if (!topic.startsWith('3ST-TICKET:')) return sendTemp(message.channel, '❌ This is not a 3ST ticket channel.', 5000);
      const topicParts = topic.split(':');
      const ownerId = topicParts[1];
      const ticketConfig = data.tickets[topicParts[2]];
      const tagIds = ticketConfig?.tagIds || (ticketConfig?.tagId ? [ticketConfig.tagId] : []);
      const tagTypes = ticketConfig?.tagTypes || (ticketConfig?.tagType ? [ticketConfig.tagType] : []);
      const isSelectedUser = tagIds.some((id, i) => tagTypes[i] === 'user' && id === message.author.id);
      const isSelectedRole = tagIds.some((id, i) => tagTypes[i] === 'role' && message.member.roles.cache.has(id));
      const isStaff = hasPerm(message.member, PermissionsBitField.Flags.ManageChannels);
      if (message.author.id !== ownerId && !isSelectedUser && !isSelectedRole && !isStaff) return sendTemp(message.channel, '❌ Only the ticket creator, selected ticket staff, or staff with Manage Channels can close this ticket.', 5000);
      const reason = args.join(' ').trim();
      if (!reason) return sendTemp(message.channel, `Enter a reason to close this ticket. Example: ${prefix}closeticket Duplicate ticket.`, 6000);
      const ticket = message.channel, category = ticket.parent;
      if (isStaff) {
        const stats = staffStatsFor(message.guild.id, message.author.id);
        stats.ticketsClosed = (stats.ticketsClosed || 0) + 1;
        stats.lastSeen = Date.now();
        saveData();
      }
      await auditLog(message.guild, '🔒 Ticket Closed', `${ticket} was closed by ${message.author}.`, 0xED4245, [
        { name: 'Closed By', value: `${message.author.tag} (${message.author.id})` },
        { name: 'Ticket Creator', value: `<@${ownerId}> (${ownerId})` },
        { name: 'Channel', value: `#${ticket.name} (${ticket.id})` },
        { name: 'Category', value: category ? `${category.name} (${category.id})` : 'Unknown' },
        { name: 'Close Reason', value: truncate(reason, 1000) }
      ]);
      await safeDelete(message);
      await ticket.send(`🔒 Ticket closed by ${message.author}. **Reason:** ${reason}`);
      setTimeout(() => ticket.delete(`Ticket closed by ${message.author.tag}: ${reason}`.slice(0, 512)).catch(() => {}), 1500);
      return;
    }
    // SAY — use raw message content so spacing, newlines, #, @ and Discord formatting survive.
    if (cmd === 'say') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need **Manage Server** permission.', 5000);
      const rawSay = message.content.slice(prefix.length + cmd.length).trimStart();
      const files = [...message.attachments.values()].map(a => a.url);
      if (!rawSay && files.length === 0) return sendTemp(message.channel, `Usage: ${prefix}say <message> (you can also attach a photo)`, 5000);
      await safeDelete(message);
      return message.channel.send({ content: rawSay || undefined, files, allowedMentions: { parse: [] } });
    }

    // REPLY — reply/select a message first, then use !reply <message>; attachments are forwarded too.
    if (cmd === 'reply') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need **Manage Server** permission.', 5000);
      const rawReply = message.content.slice(prefix.length + cmd.length).trimStart();
      const files = [...message.attachments.values()].map(a => a.url);
      const referenceId = message.reference?.messageId;
      if (!referenceId) return sendTemp(message.channel, `❌ First reply to the message you want to target, then use ${prefix}reply <message>.`, 6000);
      if (!rawReply && files.length === 0) return sendTemp(message.channel, `Usage: ${prefix}reply <message> (you can also attach a photo)`, 5000);
      const referenced = await message.channel.messages.fetch(referenceId).catch(() => null);
      if (!referenced) return sendTemp(message.channel, '❌ I could not find the selected message.', 5000);
      await safeDelete(message);
      return message.channel.send({
        content: rawReply || undefined,
        files,
        reply: { messageReference: referenced.id, failIfNotExists: false },
        allowedMentions: { parse: [] },
      });
    }
    // 67 NOOB — five-minute role, nickname and message reaction.
    if(cmd==='67'){
      const allowed=message.member.roles.cache.has(LEVEL_67_ROLE_ID)||isOwnerMember(message.member);
      if(!allowed)return sendTemp(message.channel,'❌ You need the Level 67 or Owner role to use this.',5000);
      if(String(args[0]||'').toLowerCase()!=='give'||!target)return sendTemp(message.channel,`Usage: ${prefix}67 give @user`,5000);
      if(target.id===message.author.id)return sendTemp(message.channel,'❌ You cannot 67 yourself.',5000);
      const me=message.guild.members.me,role=message.guild.roles.cache.get(GIFT_6777_ROLE_ID);
      if(!me?.permissions.has(PermissionsBitField.Flags.ManageRoles)||!me.permissions.has(PermissionsBitField.Flags.ManageNicknames))
        return sendTemp(message.channel,'❌ I need Manage Roles and Manage Nicknames permissions.',6000);
      if(!role||me.roles.highest.position<=role.position)return sendTemp(message.channel,'❌ I cannot manage the configured 67 NOOBBB role. Check its position above the bot.',6000);
      const effectKey=key(message.guild.id,target.id),existing=data.active67?.[effectKey];
      try{
        if(!existing)data.active67[effectKey]={previousNickname:target.nickname,hadRole:target.roles.cache.has(GIFT_6777_ROLE_ID),expiresAt:Date.now()+300000};
        else data.active67[effectKey].expiresAt=Date.now()+300000;
        await target.roles.add(role,`67 effect activated by ${message.author.tag}`);
        await target.setNickname('677 NOOB LOL',`67 effect activated by ${message.author.tag}`);
        saveData();schedule67Effect(message.guild,target.id,data.active67[effectKey].expiresAt);
        return sendTemp(message.channel,`💀 ${target} has been 67'ed for 5 minutes.`,5000);
      }catch(error){console.error('67 command error:',error);if(!existing)delete data.active67[effectKey];saveData();return sendTemp(message.channel,'❌ I could not apply the 67 effect. Check my role and nickname permissions.',6000);}
    }

    // KICK
    if (cmd === 'kick') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.KickMembers)) return sendTemp(message.channel, '❌ You need **Kick Members** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}kick @user [reason]`, 5000);
      if (!canAct(message.member, target)) return sendTemp(message.channel, '❌ You cannot kick that member because of role hierarchy.', 5000);
      const reason = cleanReason(args.filter(x => !x.startsWith('<@')));
      await dmModeration(target.user, message.guild, 'kick', message.author, reason);
      await cleanupRecentTargetMessages(message.guild,target.id,message.channel);
      await target.kick(reason || undefined);
      recordStaffAction(message.guild.id, message.author.id, 'kick', target.id, reason, '3st');
      await auditLog(message.guild, '👢 Member Kicked', `${target.user} was kicked by ${message.author}.`, 0xE67E22, [
        { name: 'Reason', value: reason || 'No reason' },
      ]);
      return message.channel.send(`👢 **${target.user.tag}** was kicked${reason ? ` — ${reason}` : ''}.`).catch(() => {});
    }

    // BAN
    if (cmd === 'ban') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.BanMembers)) return sendTemp(message.channel, '❌ You need **Ban Members** permission.', 5000);
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}ban @user [reason]`, 5000);
      if (!canAct(message.member, target)) return sendTemp(message.channel, '❌ You cannot ban that member because of role hierarchy.', 5000);
      const reason = cleanReason(args.filter(x => !x.startsWith('<@')));
      await dmModeration(target.user, message.guild, 'ban', message.author, reason);
      await cleanupRecentTargetMessages(message.guild,target.id,message.channel);
      await target.ban({ reason: reason || undefined });
      recordStaffAction(message.guild.id, message.author.id, 'ban', target.id, reason, '3st');
      await auditLog(message.guild, '🔨 Member Banned', `${target.user} was banned by ${message.author}.`, 0xE74C3C, [
        { name: 'Reason', value: reason || 'No reason' },
      ]);
      return message.channel.send(`🔨 **${target.user.tag}** was banned${reason ? ` — ${reason}` : ''}.`).catch(() => {});
    }

    // UNBAN
    if (cmd === 'unban') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.BanMembers)) return sendTemp(message.channel, '❌ You need **Ban Members** permission.', 5000);
      const id = message.mentions.users.first()?.id || args.find(x => /^\d{15,25}$/.test(x));
      if (!/^\d{15,25}$/.test(id || '')) return sendTemp(message.channel, `Usage: ${prefix}unban @user (or user ID)`, 5000);
      const ban = await message.guild.bans.fetch(id).catch(() => null);
      if (!ban) return sendTemp(message.channel, '❌ That member is not banned.', 5000);
      await message.guild.members.unban(id, `Unbanned by ${message.author.tag}`);
      recordStaffAction(message.guild.id, message.author.id, 'unban', id, `Unbanned by ${message.author.tag}`, '3st');
      return sendTemp(message.channel, `✅ Unbanned **${ban.user.tag}**.`, 6000);
    }


    // USER REPORTS
    if (cmd === 'report') {
      if (!target) return sendTemp(message.channel, `Usage: ${prefix}report @user <reason>`, 5000);
      if (target.id === message.author.id || target.user.bot) {
        return sendTemp(message.channel, '❌ You cannot report yourself or a bot.', 5000);
      }

      const reason = cleanReason(removeMentionArgs(args));
      if (!reason) return sendTemp(message.channel, `Usage: ${prefix}report @user <reason>`, 5000);
      if (reason.length > 1000) return sendTemp(message.channel, '❌ Your report reason is too long.', 5000);

      const cooldownKey = key(message.guild.id, message.author.id);
      const now = Date.now();
      const savedUntil = Number(data.reportCooldowns?.[cooldownKey] || 0);
      const memoryUntil = reportCooldowns.get(cooldownKey) || 0;
      const cooldownUntil = Math.max(savedUntil, memoryUntil);
      if (cooldownUntil > now) {
        return sendTemp(message.channel, `⏳ You can submit another report in **${prettyDuration(cooldownUntil - now)}**.`, 6000);
      }

      const reportChannelId = data.reportLogs?.[message.guild.id];
      const reportChannel = reportChannelId ? message.guild.channels.cache.get(reportChannelId) : null;
      if (!reportChannel || !reportChannel.isTextBased()) {
        return sendTemp(message.channel, `❌ Report logging is not set up. An admin should run ${prefix}setupreport #channel.`, 7000);
      }

      const reportEmbed = new EmbedBuilder()
        .setColor(0xED4245)
        .setTitle('🚨 3ST User Report')
        .addFields(
          { name: 'Reported By', value: `${message.author} (${message.author.tag})`, inline: true },
          { name: 'Reported Member', value: `${target} (${target.user.tag})`, inline: true },
          { name: 'Reason', value: truncate(reason, 1000), inline: false },
          { name: 'Channel', value: `${message.channel} (${message.channel.id})`, inline: false },
        )
        .setTimestamp();

      try {
        await reportChannel.send({ embeds: [reportEmbed] });
      } catch (err) {
        console.error('Report log error:', err);
        return sendTemp(message.channel, '❌ I could not submit the report right now.', 6000);
      }

      const until = now + (7 * 60 * 1000);
      if (!data.reportsReceived) data.reportsReceived = {};
      const reportedKey = key(message.guild.id, target.id);
      data.reportsReceived[reportedKey] = Number(data.reportsReceived[reportedKey] || 0) + 1;
      reportCooldowns.set(cooldownKey, until);
      data.reportCooldowns[cooldownKey] = until;
      saveData();
      await safeDelete(message);
      return message.channel.send('report successfully submitted');
    }

    // REPORT LOG SETUP — connect to an existing channel only; never create a channel.
    if (cmd === 'setupreportlog' || cmd === 'setupreport') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.Administrator)) {
        return sendTemp(message.channel, `❌ Only members with **Administrator** permission can use ${prefix}setupreport or ${prefix}setupreportlog.`, 5000);
      }

      const mentionedChannel = message.mentions.channels.first();
      const requestedId = args.find(x => /^\d{15,25}$/.test(x));
      const reportChannel = mentionedChannel ||
        (requestedId ? message.guild.channels.cache.get(requestedId) : null) ||
        (message.channel.type === ChannelType.GuildText ? message.channel : null);

      if (!reportChannel || !reportChannel.isTextBased() || reportChannel.guildId !== message.guild.id) {
        return sendTemp(message.channel, `❌ Use ${prefix}setupreport #existing-channel (or run it inside the report channel). No channel will be created.`, 7000);
      }

      const me = message.guild.members.me;
      const canWrite = me && reportChannel.permissionsFor(me).has([
        PermissionsBitField.Flags.ViewChannel,
        PermissionsBitField.Flags.SendMessages,
        PermissionsBitField.Flags.EmbedLinks,
      ]);
      if (!canWrite) return sendTemp(message.channel, '❌ I cannot write in that report channel. Give the bot View Channel, Send Messages and Embed Links.', 7000);

      data.reportLogs[message.guild.id] = reportChannel.id;
      saveData();
      await reportChannel.send({
        embeds: [new EmbedBuilder()
          .setColor(0xED4245)
          .setTitle('🚨 3ST User Report Log Connected')
          .setDescription('User reports will be logged here with the reporter, reported member and reason.')
          .addFields({ name: 'Channel', value: String(reportChannel) })
          .setTimestamp()]
      }).catch(() => {});
      return sendTemp(message.channel, `✅ 3ST User Reports are now connected to ${reportChannel}.`, 6000);
    }

    // AUDIT LOG SETUP — connect to an EXISTING channel; never create one.
    if (cmd === 'setupaudit') {
      if (!hasPerm(message.member, PermissionsBitField.Flags.Administrator)) {
        return sendTemp(message.channel, `❌ Only members with **Administrator** permission can use ${prefix}setupaudit.`, 5000);
      }

      const mentionedChannel = message.mentions.channels.first();
      const requestedId = args.find(x => /^\d{15,25}$/.test(x));
      const auditChannel = mentionedChannel ||
        (requestedId ? message.guild.channels.cache.get(requestedId) : null) ||
        (message.channel.type === ChannelType.GuildText ? message.channel : null);

      if (!auditChannel || !auditChannel.isTextBased() || auditChannel.guildId !== message.guild.id) {
        return sendTemp(message.channel, `❌ Use ${prefix}setupaudit #existing-audit-channel (or run ${prefix}setupaudit inside that channel).`, 7000);
      }

      const me = message.guild.members.me;
      const canWrite = me && auditChannel.permissionsFor(me).has([
        PermissionsBitField.Flags.ViewChannel,
        PermissionsBitField.Flags.SendMessages,
        PermissionsBitField.Flags.EmbedLinks,
      ]);
      if (!canWrite) return sendTemp(message.channel, '❌ I cannot write in that audit channel. Give the bot View Channel, Send Messages and Embed Links.', 7000);

      data.auditChannels[message.guild.id] = auditChannel.id;
      saveData();
      await auditChannel.send({
        embeds: [new EmbedBuilder()
          .setColor(0x5865F2)
          .setTitle('🛡️ 3ST Audit Log Connected')
          .setDescription('This existing channel is now the 3ST bot audit-log destination.')
          .addFields({ name: 'Channel', value: String(auditChannel) })
          .setTimestamp()]
      }).catch(() => {});
      return sendTemp(message.channel, `✅ 3ST audit logs are now connected to ${auditChannel}.`, 6000);
    }
    // HELP / COMMANDS
    if (cmd === 'commands') {
      return message.channel.send(buildCommandsPayload(prefix, 0));
    }
    if (cmd === 'embed') {
      if (!message.member.permissions.has(PermissionsBitField.Flags.ManageMessages) && !isAdministrator(message.member)) {
        return sendTemp(message.channel, 'You need Manage Messages to create embeds.', 6000);
      }
      const raw = message.content.slice(prefix.length + cmd.length).trimStart();
      if (!raw) return sendTemp(message.channel, `Usage: ${prefix}embed #HEX <message text> (Markdown, new lines, mentions and attached photos supported).`, 8000);
      const legacyParts = raw.split('|').map(part => part.trim());
      const isLegacy = legacyParts.length >= 3 && /^#?[0-9a-fA-F]{6}$/.test(legacyParts[0]);
      let colorText, embedText;
      if (isLegacy) {
        colorText = legacyParts[0];
        embedText = `**${legacyParts[1]}**\n\n${legacyParts.slice(2, 4).filter(Boolean).join('\n\n')}`;
      } else {
        const match = raw.match(/^(#?[0-9a-fA-F]{6})(?:\s+([\s\S]*))?$/);
        if (!match) return sendTemp(message.channel, `Usage: ${prefix}embed #0000FF <message text>`, 7000);
        colorText = match[1];
        embedText = (match[2] || '').trim();
      }
      const color = colorText.replace(/^#/, '');
      if (!/^[0-9a-fA-F]{6}$/.test(color)) return sendTemp(message.channel, 'Color must be a 6-digit hex code, like #0000FF.', 7000);
      const attachment = message.attachments.find(a => a.contentType?.startsWith('image/'));
      if (!embedText && !attachment) return sendTemp(message.channel, `Usage: ${prefix}embed #0000FF <message text> (or attach an image)`, 7000);
      const embed = new EmbedBuilder().setColor(parseInt(color, 16));
      if (embedText) embed.setDescription(embedText.slice(0, 4096));
      if (attachment) embed.setImage(attachment.url);
      await message.channel.send({ embeds: [embed], allowedMentions: { parse: ['users', 'roles'] } });
      return;
    }

    if (cmd === 'panelbutton' || cmd === 'button') {
      if (!message.member.permissions.has(PermissionsBitField.Flags.ManageMessages)) {
        return sendTemp(message.channel, 'You need Manage Messages to add panel buttons.', 6000);
      }
      const raw = body.slice(cmd.length).trim();
      const parts = raw.split('|').map(part => part.trim());
      if (parts.length < 3 || !/^\d{15,22}$/.test(parts[0]) || !parts[1] || !parts[2]) {
        return sendTemp(message.channel, 'Usage: !panelbutton MESSAGE_ID | Button label | #channel or https://link', 9000);
      }
      const [messageId, label, destination] = parts;
      let url = null;
      const channelMention = destination.match(/^<#(\d{15,22})>$/);
      const channelId = channelMention?.[1] || (/^\d{15,22}$/.test(destination) ? destination : null);
      if (channelId) {
        const channel = await message.guild.channels.fetch(channelId).catch(() => null);
        if (!channel || !channel.isTextBased() || !channel.guild) {
          return sendTemp(message.channel, 'I could not find that text channel in this server.', 7000);
        }
        url = `https://discord.com/channels/${message.guild.id}/${channel.id}`;
      } else if (/^https:\/\/\S+$/i.test(destination)) {
        url = destination;
      } else {
        return sendTemp(message.channel, 'Use a channel mention/ID or a full https:// URL.', 7000);
      }

      const targetMessage = await message.channel.messages.fetch(messageId).catch(() => null);
      if (!targetMessage || targetMessage.author.id !== client.user.id) {
        return sendTemp(message.channel, 'I can only add buttons to a message sent by this bot in the same channel.', 8000);
      }
      const rows = targetMessage.components.map(row => ActionRowBuilder.from(row));
      let row = rows[rows.length - 1];
      if (!row || row.components.length >= 5) {
        if (rows.length >= 5) return sendTemp(message.channel, 'Discord allows up to 25 buttons per message.', 7000);
        row = new ActionRowBuilder();
        rows.push(row);
      }
      row.addComponents(new ButtonBuilder()
        .setLabel(label.slice(0, 80))
        .setStyle(ButtonStyle.Link)
        .setURL(url));
      await targetMessage.edit({ components: rows });
      return sendTemp(message.channel, `Added button: ${label.slice(0, 80)}`, 5000);
    }


    if (cmd === 'setwelcome' || cmd === 'setgoodbye' || cmd === 'settryout') {
      if (!message.member.permissions.has(PermissionsBitField.Flags.ManageGuild)) return sendTemp(message.channel, '❌ You need Manage Server to configure this.', 5000);
      const channel = message.mentions.channels.first() || message.guild.channels.cache.get(args[0]?.replace(/[<#>]/g, ''));
      if (!channel || !channel.isTextBased()) return sendTemp(message.channel, 'Usage: ' + prefix + cmd + ' #channel', 5000);
      if (cmd === 'setwelcome') data.welcomeChannels[message.guild.id] = channel.id;
      else if (cmd === 'setgoodbye') data.goodbyeChannels[message.guild.id] = channel.id;
      else data.tryoutChannels[message.guild.id] = channel.id;
      saveData();
      return sendTemp(message.channel, '✅ ' + (cmd === 'setwelcome' ? 'Welcome' : cmd === 'setgoodbye' ? 'Goodbye' : 'Tryout') + (cmd === 'settryout' ? ' replies will point to ' : ' messages will be sent in ') + channel + '.', 5000);
    }

    if (cmd === 'invites') {
      const member = target || message.member;
      return message.channel.send({ embeds: [buildInviteStatsEmbed(message.guild, member)] });
    }

    if (['truth','dare','tod','wyr','nhie','random'].includes(cmd)) {
      return sendTodPrompt(message, cmd);
    }

    if (cmd === 'priv') {
      const wait=cooldownSeconds(message.guild.id,message.author.id,'priv');
      if(wait)return sendTemp(message.channel,'⏳ Wait '+wait+'s before using ?priv again.',4000);
      const links=[
        'https://www.roblox.com/share?code=8a1bc8d96cd92a40904d142b6ef12975&type=Server',
        'https://www.roblox.com/share?code=4d349ea237c83a4ba4752394e347908e&type=Server',
        'https://www.roblox.com/share?code=0cf4491fa4a34f4b8bba6f7120ebb5df&type=Server',
        'https://www.roblox.com/share?code=f0d9e29386e81648b88399bfa7c89bef&type=Server'
      ];
      return message.channel.send('### 🍀 Here Is A Private Server Link You Can Use 🔥\n'+links[Math.floor(Math.random()*links.length)]);
    }

    if (cmd === 'birthday' || cmd === 'rbirthday') {
      if(!hasAnyRoleOrAdmin(message.member,[STAFF_ROLE_ID]))return sendTemp(message.channel,'❌ Staff only.',5000);
      if(!target)return sendTemp(message.channel,'Usage: '+prefix+cmd+' @user',5000);
      const roleId=BIRTHDAY_ROLE_ID;
      if(cmd==='rbirthday'){
        const existing=(data.activeTimedReactions[key(message.guild.id,target.id)]||[]).find(x=>x.kind==='birthday');
        if(existing)await expireTimedReaction(message.guild,target.id,'birthday');
        else if(target.roles.cache.has(roleId))await target.roles.remove(roleId,'Birthday effect manually removed').catch(()=>{});
        return sendTemp(message.channel,'🎂 Removed the birthday effect from '+target+'.',5000);
      }
      if(!message.guild.members.me?.permissions.has(PermissionsBitField.Flags.ManageRoles))return sendTemp(message.channel,'❌ I need Manage Roles.',5000);
      const role=message.guild.roles.cache.get(roleId);if(!role)return sendTemp(message.channel,'❌ Birthday role not found.',5000);
      await target.roles.add(role,'Birthday effect by '+message.author.tag);
      const birthdayEmoji=message.guild.emojis.cache.find(e=>e.name==='Birthday_Cake')||'🎂';
      scheduleTimedReaction(message.guild,target.id,{kind:'birthday',emoji:String(birthdayEmoji),roleId:roleId,expiresAt:Date.now()+86400000});
      return sendTemp(message.channel,'🎂 '+target+' has the birthday role and reactions for 24 hours.',5000);
    }

    if (cmd === '6777' || cmd === 'poop' || cmd === 'reactset') {
      if(!target)return sendTemp(message.channel,'Usage: '+prefix+cmd+' @user'+(cmd==='reactset'?' emoji duration':''),5000);
      let kind,emoji,roleId=null,duration;
      if(cmd==='6777'){
        if(!hasAnyRoleOrAdmin(message.member,[LEVEL_67_ROLE_ID]))return sendTemp(message.channel,'❌ Only Level 67 members can use this.',5000);
        kind='6777';emoji=message.guild.emojis.cache.find(e=>e.name==='6777');if(!emoji)return sendTemp(message.channel,'❌ I could not find the 6777 emoji in this server.',5000);roleId=GIFT_6777_ROLE_ID;duration=300000;
      }else if(cmd==='poop'){
        if(!hasAnyRoleOrAdmin(message.member,[STAFF_ROLE_ID]))return sendTemp(message.channel,'❌ Staff only.',5000);
        const wait=cooldownSeconds(message.guild.id,message.author.id,'poop');if(wait)return sendTemp(message.channel,'⏳ Wait '+wait+'s before using ?poop again.',4000);
        kind='poop';emoji='💩';roleId=POOP_ROLE_ID;duration=300000;
      }else{
        const allowed=[STAFF_ROLE_ID, LEVEL_67_ROLE_ID, BLEHHH_BOOSTER_ROLE_ID, BLEHHH_BOOSTER_TOO_ROLE_ID];
        if(!isOwnerMember(message.member)&&!hasAnyRoleOrAdmin(message.member,allowed))return sendTemp(message.channel,'you dont have permission to use this',5000);
        const rest=args.filter(x=>!/^<@!?\d+>$/.test(x));
        emoji=rest[0];duration=parseDuration(rest[1]);
        if(!emoji||!duration||duration>2592000000)return sendTemp(message.channel,'Usage: '+prefix+'reactset @user emoji duration (max 30 days)',6000);
        kind='reactset-'+message.author.id;
      }
      if(roleId){
        if(!message.guild.members.me?.permissions.has(PermissionsBitField.Flags.ManageRoles))return sendTemp(message.channel,'❌ I need Manage Roles.',5000);
        const role=message.guild.roles.cache.get(roleId);if(!role)return sendTemp(message.channel,'❌ Configured role not found.',5000);
        await target.roles.add(role,kind+' effect by '+message.author.tag);
      }
      scheduleTimedReaction(message.guild,target.id,{kind:kind,emoji:String(emoji),roleId:roleId,expiresAt:Date.now()+duration});
      return sendTemp(message.channel,String(emoji)+' Applied to '+target+' for '+prettyDuration(duration)+'.',5000);
    }

    if (cmd === 'help') {
      const wanted = (args[0] || '').toLowerCase().replace(prefix, '');
      const found = commandList(prefix).find(([a]) => a.toLowerCase().replaceAll(prefix, '').split(/[ /]/)[0] === wanted);
      if (!found) return sendTemp(message.channel, `Use ${prefix}commands to see every command.`, 6000);
      const e = new EmbedBuilder().setColor(0x5865F2).setTitle(`Help: ${wanted}`).setDescription(found[1]).addFields({ name: 'Usage', value: found[0] });
      return message.channel.send({ embeds: [e] });
    }
  } catch (err) {
    console.error(`[${message.guild?.name}] ${cmd}`, err);
    return sendTemp(message.channel, `❌ Something went wrong while running \`${cmd}\`. Check my permissions and role position.`, 7000);
  }
}
client.on('messageCreate', handleCommandMessage);

client.on('interactionCreate', async (interaction) => {
  try {
    if (interaction.guildId && interaction.guildId !== THREE_ST_GUILD_ID) {
      if (interaction.isRepliable()) return interaction.reply({ content: '❌ 3ST Bot is configured for the 3ST server only.', ephemeral: true }).catch(() => {});
      return;
    }
    if(interaction.isButton()&&interaction.customId.startsWith('emergency:')){
      const [,action,guildId,allowedUserId]=interaction.customId.split(':');
      const confirmer=await interaction.guild.members.fetch(interaction.user.id).catch(()=>null);
      if(interaction.user.id!==allowedUserId||(interaction.user.id!==interaction.guild.ownerId&&!isOwnerMember(confirmer))||interaction.guildId!==guildId)
        return interaction.reply({content:'❌ You are not authorized to confirm this cleanup.',ephemeral:true});
      if(action==='cancel')return interaction.update({content:'Cleanup cancelled.',embeds:[],components:[]});
      await interaction.deferReply({ephemeral:true});
      await performEmergencyCleanup(interaction.guild);
      return interaction.editReply('✅ Cleanup completed. 3ST Bot messages were removed and bot interactions are disabled. Your messages and saved bot records were preserved.');
    }
    if(interaction.guildId&&data.emergencyCleanup?.[interaction.guildId])
      return interaction.reply({content:'3ST Bot interactions are disabled in this server.',ephemeral:true}).catch(()=>{});
    if(interaction.isChatInputCommand()) return await dispatchSlashCommand(interaction);
    if (interaction.isButton() && interaction.customId.startsWith('commands:')) {
      const [, action, currentRaw] = interaction.customId.split(':');
      const current = Number(currentRaw) || 0;
      const prefix = getPrefix(interaction.guildId);
      const pageCount = Math.max(1, new Set(commandList(prefix).map(([, , category]) => category)).size);
      let next = current;
      if (action === 'next') next = Math.min(pageCount - 1, current + 1);
      if (action === 'prev') next = Math.max(0, current - 1);
      if (action === 'home') next = 0;
      return interaction.update(buildCommandsPayload(prefix, next));
    }

    // WEBHOOK STUDIO — all actions are permission-checked and scoped to saved webhooks.
    const canManageWebhooks=()=>Boolean(interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageWebhooks));
    const savedWebhooks=()=>data.webhooks?.[interaction.guildId]||{};
    const findSavedWebhook=id=>savedWebhooks()[id]||null;

    if(interaction.isButton()&&interaction.customId==='webhook:create'){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId('webhook:create:modal').setTitle('Create a Webhook');
      const field=(id,label,placeholder,style=TextInputStyle.Short,required=false,max=400)=>new TextInputBuilder().setCustomId(id).setLabel(label).setPlaceholder(placeholder).setStyle(style).setRequired(required).setMaxLength(max);
      modal.addComponents(
        new ActionRowBuilder().addComponents(field('webhook:name','Webhook name','3ST Announcements',TextInputStyle.Short,true,80)),
        new ActionRowBuilder().addComponents(field('webhook:channel','Destination channel ID','Paste a text channel ID',TextInputStyle.Short,true,25)),
        new ActionRowBuilder().addComponents(field('webhook:avatar','Avatar image URL','https://...',TextInputStyle.Short,false,400))
      );
      return interaction.showModal(modal);
    }

    if(interaction.isModalSubmit()&&interaction.customId==='webhook:create:modal'){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const name=interaction.fields.getTextInputValue('webhook:name').trim();
      const channelId=interaction.fields.getTextInputValue('webhook:channel').trim().replace(/^<#|>$/g,'');
      const avatar=interaction.fields.getTextInputValue('webhook:avatar').trim();
      if(!/^\d{15,25}$/.test(channelId))return interaction.reply({content:'❌ Enter a valid text channel ID.',ephemeral:true});
      if(avatar&&!/^https:\/\/\S+$/i.test(avatar))return interaction.reply({content:'❌ Avatar must be a valid HTTPS image URL.',ephemeral:true});
      const channel=await interaction.guild.channels.fetch(channelId).catch(()=>null);
      if(!channel||![ChannelType.GuildText,ChannelType.GuildAnnouncement].includes(channel.type))
        return interaction.reply({content:'❌ Choose a server text or announcement channel.',ephemeral:true});
      try{
        const webhook=await channel.createWebhook({name,avatar:avatar||undefined,reason:`Webhook created by ${interaction.user.tag} using 3ST Bot Webhook Studio`});
        if(!webhook.token)throw new Error('Discord did not return a webhook token.');
        if(!data.webhooks[interaction.guildId])data.webhooks[interaction.guildId]={};
        data.webhooks[interaction.guildId][webhook.id]={id:webhook.id,token:webhook.token,channelId,name,createdBy:interaction.user.id,createdAt:Date.now(),lastMessageId:null};
        saveData();
        const row=new ActionRowBuilder().addComponents(
          new ButtonBuilder().setCustomId(`webhook:compose:${webhook.id}`).setLabel('Compose Message').setEmoji('✍️').setStyle(ButtonStyle.Primary),
          new ButtonBuilder().setCustomId(`webhook:update:${webhook.id}`).setLabel('Update Last').setEmoji('♻️').setStyle(ButtonStyle.Secondary),
          new ButtonBuilder().setCustomId(`webhook:buttons:${webhook.id}`).setLabel('Add Link Buttons').setEmoji('🔗').setStyle(ButtonStyle.Secondary),
          new ButtonBuilder().setCustomId(`webhook:schedule:${webhook.id}`).setLabel('Schedule').setEmoji('🗓️').setStyle(ButtonStyle.Secondary),
          new ButtonBuilder().setCustomId(`webhook:delete:${webhook.id}`).setLabel('Delete Webhook').setEmoji('🗑️').setStyle(ButtonStyle.Danger)
        );
        return interaction.reply({content:`✅ Webhook **${name}** created in <#${channelId}>. Use the controls below to compose messages or manage it.`,components:[row],ephemeral:true});
      }catch(error){console.error('Webhook create error:',error);return interaction.reply({content:'❌ I could not create that webhook. Check my Manage Webhooks permission and channel permissions.',ephemeral:true});}
    }

    if(interaction.isButton()&&interaction.customId==='webhook:list'){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const live=await interaction.guild.fetchWebhooks().catch(()=>null);
      if(!live)return interaction.reply({content:'❌ I could not fetch this server’s webhooks. Check Manage Webhooks.',ephemeral:true});
      if(!data.webhooks[interaction.guildId])data.webhooks[interaction.guildId]={};
      for(const hook of live.values()){
        const prior=data.webhooks[interaction.guildId][hook.id]||{};
        data.webhooks[interaction.guildId][hook.id]={...prior,id:hook.id,name:hook.name,channelId:hook.channelId,createdBy:prior.createdBy||hook.owner?.id||null,token:prior.token||null};
      }
      saveData();
      const entries=live.map(h=>({id:h.id,name:h.name,channelId:h.channelId}));
      if(!entries.length)return interaction.reply({content:'No webhooks exist in this server yet.',ephemeral:true});
      const menu=new StringSelectMenuBuilder().setCustomId('webhook:select').setPlaceholder('Choose a webhook to manage').addOptions(entries.slice(0,25).map(w=>({label:String(w.name||'Webhook').slice(0,100),description:`Channel ${w.channelId||'unknown'}`.slice(0,100),value:w.id})));
      return interaction.reply({content:'Select a saved webhook:',components:[new ActionRowBuilder().addComponents(menu)],ephemeral:true});
    }

    if(interaction.isStringSelectMenu()&&interaction.customId==='webhook:select'){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.values[0],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ That saved webhook no longer exists.',ephemeral:true});
      const row=new ActionRowBuilder().addComponents(
        new ButtonBuilder().setCustomId(`webhook:editmeta:${id}`).setLabel('Edit Webhook').setStyle(ButtonStyle.Primary),
        new ButtonBuilder().setCustomId(`webhook:compose:${id}`).setLabel('Compose / Resend').setStyle(ButtonStyle.Secondary),
        new ButtonBuilder().setCustomId(`webhook:update:${id}`).setLabel('Update Last').setStyle(ButtonStyle.Secondary),
        new ButtonBuilder().setCustomId(`webhook:buttons:${id}`).setLabel('Add Link Buttons').setStyle(ButtonStyle.Secondary),
        new ButtonBuilder().setCustomId(`webhook:schedule:${id}`).setLabel('Schedule').setStyle(ButtonStyle.Secondary)
      );
      const deleteRow=new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId(`webhook:delete:${id}`).setLabel('Delete').setStyle(ButtonStyle.Danger));
      return interaction.update({content:`**${record.name}** • <#${record.channelId}>\nWebhook ID: \`${id}\`\nLast message: ${record.lastMessageId?record.lastMessageId:'None'}\n${record.token?'3ST Bot can compose and edit messages.':'Existing webhook: settings can be edited; composing needs its original token.'}`,components:[row,deleteRow]});
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:editmeta:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],live=await interaction.guild.fetchWebhooks().catch(()=>null),hook=live?.get(id);
      if(!hook)return interaction.reply({content:'❌ I could not find that webhook in this server.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId(`webhook:editmeta:modal:${id}`).setTitle('Edit Webhook Settings');
      const field=(fid,label,value,required=false,max=400)=>new TextInputBuilder().setCustomId(fid).setLabel(label).setValue(String(value||'').slice(0,max)).setStyle(TextInputStyle.Short).setRequired(required).setMaxLength(max);
      modal.addComponents(new ActionRowBuilder().addComponents(field('webhook:name','Webhook name',hook.name,true,80)),new ActionRowBuilder().addComponents(field('webhook:channel','Destination channel ID',hook.channelId,true,25)),new ActionRowBuilder().addComponents(field('webhook:avatar','Avatar image URL (blank keeps current)','',false,400)));
      return interaction.showModal(modal);
    }
    if(interaction.isModalSubmit()&&interaction.customId.startsWith('webhook:editmeta:modal:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[3],name=interaction.fields.getTextInputValue('webhook:name').trim(),channelId=interaction.fields.getTextInputValue('webhook:channel').trim().replace(/^<#|>$/g,''),avatar=interaction.fields.getTextInputValue('webhook:avatar').trim();
      if(!name||!/^\d{15,25}$/.test(channelId))return interaction.reply({content:'❌ Enter a webhook name and valid destination channel ID.',ephemeral:true});
      if(avatar){let parsed;try{parsed=new URL(avatar);}catch{}if(!parsed||parsed.protocol!=='https:')return interaction.reply({content:'❌ Avatar must be a valid HTTPS image URL.',ephemeral:true});}
      const channel=await interaction.guild.channels.fetch(channelId).catch(()=>null);
      if(!channel||![ChannelType.GuildText,ChannelType.GuildAnnouncement].includes(channel.type))return interaction.reply({content:'❌ Choose a text or announcement channel in this server.',ephemeral:true});
      try{
        const fresh=await interaction.guild.fetchWebhooks(),selected=fresh.get(id);if(!selected)throw new Error('Webhook not found');
        await selected.edit({name,channel:channel.id,...(avatar?{avatar}:{}),reason:'Webhook edited by '+interaction.user.tag+' in 3ST Bot'});
        const record=data.webhooks[interaction.guildId]?.[id]||{id:id,token:null};
        Object.assign(record,{id:id,name:name,channelId:channel.id});if(!data.webhooks[interaction.guildId])data.webhooks[interaction.guildId]={};data.webhooks[interaction.guildId][id]=record;saveData();
        return interaction.reply({content:'✅ Updated **'+name+'** and moved it to <#'+channel.id+'>.',ephemeral:true});
      }catch(error){console.error('Webhook metadata edit failed:',error);return interaction.reply({content:'❌ I could not edit that webhook. Check the bot’s Manage Webhooks permission.',ephemeral:true});}
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:update:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],record=findSavedWebhook(id);
      if(!record||!record.lastMessageId)return interaction.reply({content:'❌ This webhook has no saved last message to update yet. Compose and send one first.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId(`webhook:update:modal:${id}`).setTitle('Update Last Webhook Message');
      const field=(fieldId,label,placeholder,style=TextInputStyle.Short,required=false,max=3000)=>new TextInputBuilder().setCustomId(fieldId).setLabel(label).setPlaceholder(placeholder).setStyle(style).setRequired(required).setMaxLength(max);
      modal.addComponents(
        new ActionRowBuilder().addComponents(field('webhook:content','Message content','Replacement text (optional)',TextInputStyle.Paragraph,false,2000)),
        new ActionRowBuilder().addComponents(field('webhook:title','Embed title','Replacement title (optional)',TextInputStyle.Short,false,256)),
        new ActionRowBuilder().addComponents(field('webhook:description','Embed description','Replacement description (optional)',TextInputStyle.Paragraph,false,4000)),
        new ActionRowBuilder().addComponents(field('webhook:color','Embed colour','#5865F2',TextInputStyle.Short,false,7)),
        new ActionRowBuilder().addComponents(field('webhook:image','Image URL (line 1) / Title link URL (line 2)','Image URL (optional)\\nTitle link URL (optional)',TextInputStyle.Paragraph,false,800))
      );
      return interaction.showModal(modal);
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:compose:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId(`webhook:compose:modal:${id}`).setTitle('Compose Webhook Message');
      const field=(fieldId,label,placeholder,style=TextInputStyle.Short,required=false,max=4000)=>new TextInputBuilder().setCustomId(fieldId).setLabel(label).setPlaceholder(placeholder).setStyle(style).setRequired(required).setMaxLength(max);
      modal.addComponents(
        new ActionRowBuilder().addComponents(field('webhook:content','Message content','Text and mentions (optional)',TextInputStyle.Paragraph,false,2000)),
        new ActionRowBuilder().addComponents(field('webhook:title','Embed title','Title (optional)',TextInputStyle.Short,false,256)),
        new ActionRowBuilder().addComponents(field('webhook:description','Embed description','Description (optional)',TextInputStyle.Paragraph,false,4000)),
        new ActionRowBuilder().addComponents(field('webhook:color','Embed colour','#5865F2',TextInputStyle.Short,false,7)),
        new ActionRowBuilder().addComponents(field('webhook:image','Image URL (line 1) / Title link URL (line 2)','Image URL (optional)\\nTitle link URL (optional)',TextInputStyle.Paragraph,false,800))
      );
      return interaction.showModal(modal);
    }

    if(interaction.isModalSubmit()&&(interaction.customId.startsWith('webhook:compose:modal:')||interaction.customId.startsWith('webhook:update:modal:'))){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const isUpdate=interaction.customId.startsWith('webhook:update:modal:');
      const id=interaction.customId.split(':')[3],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      if(isUpdate&&!record.lastMessageId)return interaction.reply({content:'❌ There is no last message to update.',ephemeral:true});
      const content=interaction.fields.getTextInputValue('webhook:content').trim();
      const title=interaction.fields.getTextInputValue('webhook:title').trim();
      const description=normalizeEmbedMarkdown(interaction.fields.getTextInputValue('webhook:description'));
      const colorRaw=interaction.fields.getTextInputValue('webhook:color').trim()||'#5865F2';
      const imageLines=interaction.fields.getTextInputValue('webhook:image').split(/\r?\n/).map(value=>value.trim()).filter(Boolean);
      const imageUrl=imageLines[0]||'';
      const titleUrl=imageLines[1]||'';
      const color=colorRaw.replace(/^#/,'');
      if(!/^[0-9a-fA-F]{6}$/.test(color))return interaction.reply({content:'❌ Embed colour must be a six-digit hex value, e.g. #5865F2.',ephemeral:true});
      if(imageLines.length>2)return interaction.reply({content:'❌ Enter at most two URLs: image URL on line 1 and title link URL on line 2.',ephemeral:true});
      if(imageUrl&&!/^https:\/\/\S+$/i.test(imageUrl))return interaction.reply({content:'❌ Embed image must be a valid HTTPS URL.',ephemeral:true});
      if(titleUrl&&!/^https:\/\/\S+$/i.test(titleUrl))return interaction.reply({content:'❌ Embed title link must be a valid HTTPS URL.',ephemeral:true});
      if(!content&&!title&&!description&&!imageUrl&&!titleUrl)return interaction.reply({content:'❌ Add message content or at least one embed field.',ephemeral:true});
      const embed=new EmbedBuilder().setColor(parseInt(color,16));
      if(title)embed.setTitle(title);
      if(titleUrl&&title)embed.setURL(titleUrl);
      if(description)embed.setDescription(description);
      if(imageUrl)embed.setImage(imageUrl);
      try{
        const hook=new WebhookClient({id:record.id,token:record.token});
        const payload={content:content||undefined,embeds:[title||description||imageUrl||titleUrl?embed:null].filter(Boolean),allowedMentions:{parse:[]}};
        const sent=isUpdate?await hook.editMessage(record.lastMessageId,payload):await hook.send(payload);
        record.lastMessageId=sent.id;record.lastMessageChannelId=record.channelId;saveData();
        return interaction.reply({content:isUpdate?`♻️ Updated the last webhook message in <#${record.channelId}>.`:`✅ Webhook message sent to <#${record.channelId}>. Message ID: \`${sent.id}\`\nUse **Add Link Buttons** to attach URL buttons.`,ephemeral:true});
      }catch(error){console.error('Webhook send error:',error);return interaction.reply({content:'❌ I could not send that webhook message. The webhook may have been deleted or its token is no longer valid.',ephemeral:true});}
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:buttons:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId(`webhook:buttons:modal:${id}`).setTitle('Add Link Buttons');
      const field=(fieldId,label,placeholder,required=false)=>new TextInputBuilder().setCustomId(fieldId).setLabel(label).setPlaceholder(placeholder).setStyle(TextInputStyle.Short).setRequired(required).setMaxLength(100);
      modal.addComponents(
        new ActionRowBuilder().addComponents(field('webhook:messageid','Message ID','Leave blank to use the latest sent message')),
        new ActionRowBuilder().addComponents(field('webhook:button1label','Button 1 label','Open website')),
        new ActionRowBuilder().addComponents(field('webhook:button1url','Button 1 HTTPS URL','https://example.com')),
        new ActionRowBuilder().addComponents(field('webhook:button2label','Button 2 label','Optional')),
        new ActionRowBuilder().addComponents(field('webhook:button2url','Button 2 HTTPS URL','https://example.com'))
      );
      return interaction.showModal(modal);
    }

    if(interaction.isModalSubmit()&&interaction.customId.startsWith('webhook:buttons:modal:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[3],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      const messageId=interaction.fields.getTextInputValue('webhook:messageid').trim()||record.lastMessageId;
      if(!messageId)return interaction.reply({content:'❌ Send a webhook message first, or provide its message ID.',ephemeral:true});
      const labels=[interaction.fields.getTextInputValue('webhook:button1label').trim(),interaction.fields.getTextInputValue('webhook:button2label').trim()];
      const urls=[interaction.fields.getTextInputValue('webhook:button1url').trim(),interaction.fields.getTextInputValue('webhook:button2url').trim()];
      const row=new ActionRowBuilder();
      for(let i=0;i<2;i++){
        if(!labels[i]&&!urls[i])continue;
        if(!labels[i]||!/^https:\/\/\S+$/i.test(urls[i]))return interaction.reply({content:`❌ Button ${i+1} needs a label and a valid HTTPS URL.`,ephemeral:true});
        row.addComponents(new ButtonBuilder().setLabel(labels[i]).setURL(urls[i]).setStyle(ButtonStyle.Link));
      }
      if(!row.components.length)return interaction.reply({content:'❌ Add at least one link button.',ephemeral:true});
      try{
        const hook=new WebhookClient({id:record.id,token:record.token});
        await hook.editMessage(messageId,{components:[row]});
        return interaction.reply({content:'✅ Link buttons added to the webhook message.',ephemeral:true});
      }catch(error){console.error('Webhook button update error:',error);return interaction.reply({content:'❌ I could not update that webhook message. Check the message ID and webhook.',ephemeral:true});}
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:schedule:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId(`webhook:schedule:modal:${id}`).setTitle('Schedule Webhook Announcement');
      const field=(fieldId,label,placeholder,style=TextInputStyle.Short,required=false,max=1000)=>new TextInputBuilder().setCustomId(fieldId).setLabel(label).setPlaceholder(placeholder).setStyle(style).setRequired(required).setMaxLength(max);
      modal.addComponents(
        new ActionRowBuilder().addComponents(field('webhook:runat','Date and time with timezone','2026-11-01T18:30+05:30',TextInputStyle.Short,true,40)),
        new ActionRowBuilder().addComponents(field('webhook:content','Message content','Announcement text (optional)',TextInputStyle.Paragraph,false,1500)),
        new ActionRowBuilder().addComponents(field('webhook:title','Embed title','Optional title',TextInputStyle.Short,false,256)),
        new ActionRowBuilder().addComponents(field('webhook:description','Embed description','Optional description',TextInputStyle.Paragraph,false,4000)),
        new ActionRowBuilder().addComponents(field('webhook:color','Embed colour','#5865F2',TextInputStyle.Short,false,7))
      );
      return interaction.showModal(modal);
    }

    if(interaction.isModalSubmit()&&interaction.customId.startsWith('webhook:schedule:modal:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[3],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      const dateText=interaction.fields.getTextInputValue('webhook:runat').trim();
      if(!/(Z|[+-]\d{2}:\d{2})$/i.test(dateText))return interaction.reply({content:'❌ Include a timezone, e.g. 2026-11-01T18:30+05:30.',ephemeral:true});
      const runAt=Date.parse(dateText);
      if(!Number.isFinite(runAt)||runAt<=Date.now())return interaction.reply({content:'❌ Enter a valid future date and time.',ephemeral:true});
      const content=interaction.fields.getTextInputValue('webhook:content').trim();
      const title=interaction.fields.getTextInputValue('webhook:title').trim();
      const description=normalizeEmbedMarkdown(interaction.fields.getTextInputValue('webhook:description'));
      const color=(interaction.fields.getTextInputValue('webhook:color').trim()||'#5865F2').replace(/^#/,'');
      if(!/^[0-9a-fA-F]{6}$/.test(color))return interaction.reply({content:'❌ Embed colour must be a six-digit hex value.',ephemeral:true});
      if(!content&&!title&&!description)return interaction.reply({content:'❌ Add message content or an embed title/description.',ephemeral:true});
      const job={id:`wh-${Date.now().toString(36)}-${Math.random().toString(36).slice(2,7)}`,guildId:interaction.guildId,webhookId:id,runAt,content,title,description,color,createdBy:interaction.user.id};
      if(!Array.isArray(data.webhookSchedules))data.webhookSchedules=[];
      data.webhookSchedules.push(job);saveData();scheduleWebhookJob(job);
      return interaction.reply({content:`🗓️ Scheduled for <t:${Math.floor(runAt/1000)}:F> (<t:${Math.floor(runAt/1000)}:R>) in <#${record.channelId}>.`,ephemeral:true});
    }

    if(interaction.isButton()&&interaction.customId==='webhook:schedules'){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const jobs=(data.webhookSchedules||[]).filter(job=>job.guildId===interaction.guildId).sort((a,b)=>a.runAt-b.runAt);
      if(!jobs.length)return interaction.reply({content:'There are no scheduled webhook announcements.',ephemeral:true});
      const menu=new StringSelectMenuBuilder().setCustomId('webhook:schedule:select').setPlaceholder('Choose a scheduled announcement to cancel').addOptions(jobs.slice(0,25).map(job=>({label:new Date(job.runAt).toLocaleString('en-GB',{timeZone:'UTC'})+' UTC',description:(job.title||job.content||'Webhook announcement').slice(0,100),value:job.id})));
      return interaction.reply({content:'Scheduled webhook announcements (times shown in UTC):',components:[new ActionRowBuilder().addComponents(menu)],ephemeral:true});
    }

    if(interaction.isStringSelectMenu()&&interaction.customId==='webhook:schedule:select'){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const job=(data.webhookSchedules||[]).find(item=>item.id===interaction.values[0]&&item.guildId===interaction.guildId);
      if(!job)return interaction.reply({content:'❌ That scheduled announcement no longer exists.',ephemeral:true});
      const row=new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId(`webhook:schedulecancel:${job.id}`).setLabel('Cancel Scheduled Announcement').setStyle(ButtonStyle.Danger));
      return interaction.reply({content:`Cancel scheduled announcement for <t:${Math.floor(job.runAt/1000)}:F>?`,components:[row],ephemeral:true});
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:schedulecancel:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],job=(data.webhookSchedules||[]).find(item=>item.id===id&&item.guildId===interaction.guildId);
      if(!job)return interaction.reply({content:'❌ Scheduled announcement not found.',ephemeral:true});
      const timer=webhookScheduleTimers.get(id);if(timer)clearTimeout(timer);webhookScheduleTimers.delete(id);
      data.webhookSchedules=data.webhookSchedules.filter(item=>item.id!==id);saveData();
      return interaction.update({content:'✅ Scheduled announcement cancelled.',components:[]});
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:delete:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      const row=new ActionRowBuilder().addComponents(
        new ButtonBuilder().setCustomId(`webhook:deleteconfirm:${id}`).setLabel('Confirm Delete').setStyle(ButtonStyle.Danger),
        new ButtonBuilder().setCustomId('webhook:deletecancel').setLabel('Cancel').setStyle(ButtonStyle.Secondary)
      );
      return interaction.reply({content:`Delete webhook **${record.name}**? This cannot be undone.`,components:[row],ephemeral:true});
    }

    if(interaction.isButton()&&interaction.customId.startsWith('webhook:deleteconfirm:')){
      if(!canManageWebhooks())return interaction.reply({content:'❌ You need Manage Webhooks permission.',ephemeral:true});
      const id=interaction.customId.split(':')[2],record=findSavedWebhook(id);
      if(!record)return interaction.reply({content:'❌ Saved webhook not found.',ephemeral:true});
      try{
        await new WebhookClient({id:record.id,token:record.token}).delete('Deleted from 3ST Bot Webhook Studio');
        delete data.webhooks[interaction.guildId][id];saveData();
        return interaction.update({content:`✅ Webhook **${record.name}** deleted.`,components:[]});
      }catch(error){console.error('Webhook delete error:',error);return interaction.update({content:'❌ Could not delete the webhook. It may already have been removed.',components:[]});}
    }
    if(interaction.isButton()&&interaction.customId==='webhook:deletecancel')
      return interaction.update({content:'Webhook deletion cancelled.',components:[]});

    // SELECTIVE TICKET CONFIGURATION
    if (interaction.isButton() && interaction.customId.startsWith('selectiveticket:setup:')) {
      const id = interaction.customId.split(':')[2], c = data.tickets[id];
      if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
      if (interaction.user.id !== c.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can configure this.', ephemeral: true });
      const modal = new ModalBuilder().setCustomId('selectiveticket:setupmodal:' + id).setTitle('Configure Ticket Type');
      const field = (key, label, value, style, max) => new TextInputBuilder().setCustomId(key).setLabel(label).setValue(String(value || '').slice(0, max)).setStyle(style).setRequired(true).setMaxLength(max);
      modal.addComponents(
        new ActionRowBuilder().addComponents(field('stname', 'Ticket type name', c.name || 'General Support', TextInputStyle.Short, 80)),
        new ActionRowBuilder().addComponents(field('stdesc', 'Short description', c.description || 'How can our team help?', TextInputStyle.Paragraph, 900)),
        new ActionRowBuilder().addComponents(field('stchannel', 'Channel name prefix', c.channelName || 'support', TextInputStyle.Short, 40)),
        new ActionRowBuilder().addComponents(field('stcount', 'Number of questions (0–12)', String(c.questionCount || 0), TextInputStyle.Short, 2))
      );
      return interaction.showModal(modal);
    }
    if (interaction.isModalSubmit() && interaction.customId.startsWith('selectiveticket:setupmodal:')) {
      const id = interaction.customId.split(':')[2], c = data.tickets[id];
      if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
      if (interaction.user.id !== c.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can edit this.', ephemeral: true });
      const name = interaction.fields.getTextInputValue('stname').trim(), description = interaction.fields.getTextInputValue('stdesc').trim(), channelName = interaction.fields.getTextInputValue('stchannel').trim(), countText = interaction.fields.getTextInputValue('stcount').trim(), count = Number(countText);
      if (!name || !description || !channelName || !/^\d{1,2}$/.test(countText) || !Number.isInteger(count) || count < 0 || count > 12) return interaction.reply({ content: '❌ Enter all details and a whole-number question count from 0 to 12.', ephemeral: true });
      Object.assign(c, { name, title: name, buttonLabel: name, description, channelName, questionCount: count, questions: Array.from({ length: count }, (_, i) => c.questions?.[i] || '') });
      saveData();
      const category = new ChannelSelectMenuBuilder().setCustomId('selectiveticket:category:' + id).setPlaceholder('Choose ticket category').setChannelTypes(ChannelType.GuildCategory).setMinValues(1).setMaxValues(1);
      const access = new MentionableSelectMenuBuilder().setCustomId('selectiveticket:access:' + id).setPlaceholder('Staff access only — no ping').setMinValues(0).setMaxValues(25);
      const ping = new MentionableSelectMenuBuilder().setCustomId('selectiveticket:ping:' + id).setPlaceholder('Staff access + mention').setMinValues(0).setMaxValues(25);
      const rows = [new ActionRowBuilder().addComponents(category), new ActionRowBuilder().addComponents(access), new ActionRowBuilder().addComponents(ping)];
      if (count > 0) {
        const buttons = [];
        for (let page = 0; page < Math.ceil(count / 5); page++) buttons.push(new ButtonBuilder().setCustomId('selectiveticket:questions:' + id + ':' + page).setLabel('Questions ' + (page * 5 + 1) + '–' + Math.min(count, (page + 1) * 5)).setStyle(ButtonStyle.Primary));
        rows.push(new ActionRowBuilder().addComponents(...buttons));
      }
      return interaction.reply({ content: '✅ **' + name + '** saved. Choose its category and staff access. ' + (count ? 'Then configure all ' + count + ' questions.' : 'This type will ask no questions.'), components: rows, ephemeral: true });
    }
    if (interaction.isChannelSelectMenu() && interaction.customId.startsWith('selectiveticket:category:')) {
      const id = interaction.customId.split(':')[2], c = data.tickets[id];
      if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
      if (interaction.user.id !== c.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can edit this.', ephemeral: true });
      c.categoryId = interaction.values[0]; saveData();
      return interaction.reply({ content: '✅ Ticket category saved.', ephemeral: true });
    }
    if (interaction.isMentionableSelectMenu() && (interaction.customId.startsWith('selectiveticket:access:') || interaction.customId.startsWith('selectiveticket:ping:'))) {
      const isPing = interaction.customId.startsWith('selectiveticket:ping:'), id = interaction.customId.split(':')[2], c = data.tickets[id];
      if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
      if (interaction.user.id !== c.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can edit this.', ephemeral: true });
      const ids = [], types = [];
      for (const value of interaction.values) {
        if (interaction.guild.roles.cache.has(value)) { ids.push(value); types.push('role'); }
        else if (interaction.guild.members.cache.has(value)) { ids.push(value); types.push('user'); }
      }
      if (isPing) { c.pingTagIds = ids; c.pingTagTypes = types; } else { c.accessTagIds = ids; c.accessTagTypes = types; }
      const combined = new Map();
      [...(c.accessTagIds || []).map((v, i) => [v, (c.accessTagTypes || [])[i] || 'role']), ...(c.pingTagIds || []).map((v, i) => [v, (c.pingTagTypes || [])[i] || 'role'])].forEach(([v, t]) => combined.set(v, t));
      c.tagIds = [...combined.keys()]; c.tagTypes = [...combined.values()]; saveData();
      return interaction.reply({ content: isPing ? '✅ Staff access + mention saved.' : '✅ Access-only staff saved; these staff will not be pinged.', ephemeral: true });
    }
    if (interaction.isButton() && interaction.customId.startsWith('selectiveticket:questions:')) {
      const parts = interaction.customId.split(':'), id = parts[2], page = Number(parts[3]), c = data.tickets[id];
      if (!c?.selectiveTicket || c.guildId !== interaction.guildId || !Number.isInteger(page) || page < 0 || page > 2) return interaction.reply({ content: '❌ Question page not found.', ephemeral: true });
      if (interaction.user.id !== c.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can edit questions.', ephemeral: true });
      const modal = new ModalBuilder().setCustomId('selectiveticket:questionmodal:' + id + ':' + page).setTitle('Ticket Questions ' + (page + 1) + '/3');
      const rows = [];
      for (let i = 0; i < 5; i++) { const index = page * 5 + i; if (index >= c.questionCount) break; const input = new TextInputBuilder().setCustomId('q' + i).setLabel('Question ' + (index + 1)).setStyle(TextInputStyle.Paragraph).setRequired(true).setMaxLength(200); if (c.questions?.[index]) input.setValue(c.questions[index].slice(0, 200)); rows.push(new ActionRowBuilder().addComponents(input)); }
      modal.addComponents(...rows); return interaction.showModal(modal);
    }
    if (interaction.isModalSubmit() && interaction.customId.startsWith('selectiveticket:questionmodal:')) {
      const parts = interaction.customId.split(':'), id = parts[2], page = Number(parts[3]), c = data.tickets[id];
      if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
      if (interaction.user.id !== c.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can edit questions.', ephemeral: true });
      for (let i = 0; i < 5; i++) { const index = page * 5 + i; if (index >= c.questionCount) break; const answer = interaction.fields.getTextInputValue('q' + i).trim(); if (!answer) return interaction.reply({ content: '❌ Question ' + (index + 1) + ' cannot be blank.', ephemeral: true }); c.questions[index] = answer; }
      saveData(); return interaction.reply({ content: '✅ Saved question page ' + (page + 1) + ' for **' + c.name + '**.', ephemeral: true });
    }
    if (interaction.isButton() && interaction.customId.startsWith('selectiveticket:add:')) {
      const groupId = interaction.customId.split(':')[2], group = data.selectiveTicketPanels[groupId];
      if (!group || group.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Selective panel not found.', ephemeral: true });
      if (interaction.user.id !== group.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can add ticket types.', ephemeral: true });
      if (group.ticketIds.length >= 25) return interaction.reply({ content: '❌ Discord dropdowns support up to 25 ticket types per panel.', ephemeral: true });
      const id = 'st-' + Date.now().toString(36) + '-' + Math.random().toString(36).slice(2,7);
      data.tickets[id] = { guildId: group.guildId, createdBy: group.createdBy, selectiveTicket: true, selectivePanelId: groupId, panelChannelId: group.panelChannelId, panelMessageId: null, categoryId: null, name: 'New Ticket', title: 'New Ticket', description: 'How can our team help?', channelName: 'support', questionCount: 0, questions: [], tagIds: [], tagTypes: [], accessTagIds: [], accessTagTypes: [], pingTagIds: [], pingTagTypes: [] };
      group.ticketIds.push(id); saveData();
      return interaction.reply({ content: 'New ticket type created. Configure it here:', components: [new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId('selectiveticket:setup:' + id).setLabel('Configure Ticket Type').setStyle(ButtonStyle.Primary))], ephemeral: true });
    }
    if (interaction.isButton() && interaction.customId.startsWith('selectiveticket:publish:')) {
      const groupId = interaction.customId.split(':')[2], group = data.selectiveTicketPanels[groupId];
      if (!group || group.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Selective panel not found.', ephemeral: true });
      if (interaction.user.id !== group.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the creator or a Manage Server admin can publish this.', ephemeral: true });
      const configs = group.ticketIds.map(id => ({ id, c: data.tickets[id] })).filter(x => x.c?.selectiveTicket && x.c.categoryId && x.c.name && (x.c.questions || []).filter(Boolean).length === x.c.questionCount);
      if (!configs.length) return interaction.reply({ content: '❌ Configure at least one ticket type, choose its category, and finish its questions first.', ephemeral: true });
      const menu = new StringSelectMenuBuilder().setCustomId('selectiveticket:choose:' + groupId).setPlaceholder('Choose a ticket type').setMinValues(1).setMaxValues(1).addOptions(configs.map(x => ({ label: String(x.c.name).slice(0, 100), description: String(x.c.description || 'Open a ticket').slice(0, 100), value: x.id })));
      const embed = new EmbedBuilder().setColor(group.embedColor || 0x232428).setTitle(group.panelTitle || '3ST Support Centre').setDescription(normalizeEmbedMarkdown(group.panelDescription || 'Choose the type of ticket you want to open.')).setFooter({ text: group.footerText || '3ST Bot ~ Built for Rivals. United by 3ST.', iconURL: client.user.displayAvatarURL() });
      const channel = await client.channels.fetch(group.panelChannelId).catch(() => null);
      if (!channel?.isTextBased()) return interaction.reply({ content: '❌ I cannot find the panel channel.', ephemeral: true });
      let panelMessage = group.panelMessageId ? await channel.messages.fetch(group.panelMessageId).catch(() => null) : null;
      if (panelMessage) await panelMessage.edit({ embeds: [embed], components: [new ActionRowBuilder().addComponents(menu)] });
      else { panelMessage = await channel.send({ embeds: [embed], components: [new ActionRowBuilder().addComponents(menu)] }); group.panelMessageId = panelMessage.id; }
      for (const item of configs) { item.c.panelMessageId = panelMessage.id; item.c.panelChannelId = panelMessage.channelId; }
      saveData(); return interaction.reply({ content: '✅ Published dropdown panel with ' + configs.length + ' ticket type(s). Each type supports up to 12 questions.', ephemeral: true });
    }
    if (interaction.isStringSelectMenu() && interaction.customId.startsWith('selectiveticket:choose:')) {
      const groupId = interaction.customId.split(':')[2], group = data.selectiveTicketPanels[groupId], id = interaction.values[0], c = data.tickets[id];
      if (!group || group.guildId !== interaction.guildId || !c?.selectiveTicket || c.selectivePanelId !== groupId) return interaction.reply({ content: '❌ This ticket type is no longer available.', ephemeral: true });
      const existing = interaction.guild.channels.cache.find(ch => ch.type === ChannelType.GuildText && ch.topic?.startsWith('3ST-TICKET:') && ch.topic.split(':')[1] === interaction.user.id);
      if (existing) return interaction.reply({ content: 'You already have a ticket: ' + existing, ephemeral: true });
      if (!c.questionCount) return createSelectiveTicket(interaction, id, []);
      const sessionKey = interaction.guildId + ':' + interaction.user.id + ':' + id;
      data.selectiveTicketSessions[sessionKey] = { answers: [], createdAt: Date.now() }; saveData();
      return showSelectiveAnswerModal(interaction, id, 0);
    }
    if (interaction.isButton() && interaction.customId.startsWith('selectiveticket:continue:')) {
      const parts = interaction.customId.split(':'); return showSelectiveAnswerModal(interaction, parts[2], Number(parts[3]));
    }
    if (interaction.isModalSubmit() && interaction.customId.startsWith('selectiveticket:answermodal:')) {
      const parts = interaction.customId.split(':'), id = parts[2], page = Number(parts[3]), c = data.tickets[id];
      if (!c?.selectiveTicket || c.guildId !== interaction.guildId) return interaction.reply({ content: '❌ Ticket type not found.', ephemeral: true });
      const sessionKey = interaction.guildId + ':' + interaction.user.id + ':' + id, session = data.selectiveTicketSessions[sessionKey];
      if (!session || Date.now() - session.createdAt > 1800000) { delete data.selectiveTicketSessions[sessionKey]; saveData(); return interaction.reply({ content: '❌ Your ticket application expired. Please choose the ticket type again.', ephemeral: true }); }
      const start = page * 5;
      for (let i = 0; i < 5 && start + i < c.questionCount; i++) session.answers[start + i] = interaction.fields.getTextInputValue('a' + i).trim();
      saveData();
      if (start + 5 < c.questionCount) return interaction.reply({ content: '✅ Answers saved. Continue to the next page:', components: [new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId('selectiveticket:continue:' + id + ':' + (page + 1)).setLabel('Continue Questions').setStyle(ButtonStyle.Primary))], ephemeral: true });
      delete data.selectiveTicketSessions[sessionKey]; saveData();
      return createSelectiveTicket(interaction, id, session.answers);
    }
    if (interaction.isStringSelectMenu() && interaction.customId === 'ticket:managepick') {
      const id=interaction.values[0], c=data.tickets[id];
      if(!c||c.guildId!==interaction.guildId) return interaction.reply({content:'❌ Ticket configuration not found.',ephemeral:true});
      if(interaction.user.id!==c.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can edit this.',ephemeral:true});
      const row1=new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId('ticket:managedetails:'+id).setLabel('Edit Ticket Details').setEmoji('📝').setStyle(ButtonStyle.Primary),new ButtonBuilder().setCustomId('ticket:buttonsetup:'+id).setLabel('Edit Button').setEmoji('🎨').setStyle(ButtonStyle.Secondary));
      const row2=new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId('ticket:managecategory:'+id).setLabel('Change Category').setEmoji('📁').setStyle(ButtonStyle.Secondary),new ButtonBuilder().setCustomId('ticket:managetags:'+id).setLabel('Who Can See / Mention').setEmoji('👥').setStyle(ButtonStyle.Secondary),new ButtonBuilder().setCustomId('ticket:panelsetup:'+(c.panelGroupId||id)).setLabel('Edit Public Panel').setEmoji('🖼️').setStyle(ButtonStyle.Secondary));
      return interaction.reply({content:'**Manage this ticket type**\nChanges to category and staff access apply to new tickets. Public panel appearance can be edited separately.',components:[row1,row2],ephemeral:true});
    }
    if (interaction.isButton() && interaction.customId.startsWith('ticket:managedetails:')) {
      const id=interaction.customId.split(':')[2], c=data.tickets[id];
      if(!c||c.guildId!==interaction.guildId) return interaction.reply({content:'❌ Ticket configuration not found.',ephemeral:true});
      if(interaction.user.id!==c.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can edit this.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId('ticket:managedetailsmodal:'+id).setTitle('Edit Ticket Details');
      const f=(field,label,value,style,max)=>new TextInputBuilder().setCustomId(field).setLabel(label).setValue(String(value??'').slice(0,max)).setStyle(style).setRequired(true).setMaxLength(max);
      modal.addComponents(new ActionRowBuilder().addComponents(f('edit:name','Ticket/channel name',c.name||'ticket',TextInputStyle.Short,80)),new ActionRowBuilder().addComponents(f('edit:title','Ticket embed title',c.title||c.name||'Create Ticket',TextInputStyle.Short,256)),new ActionRowBuilder().addComponents(f('edit:description','Ticket description',c.description||'How can we help?',TextInputStyle.Paragraph,1000)),new ActionRowBuilder().addComponents(f('edit:color','Ticket/channel color (#HEX)','#'+Number(c.color??0x5865F2).toString(16).padStart(6,'0'),TextInputStyle.Short,7)),new ActionRowBuilder().addComponents(f('edit:embedcolor','Embed color (#HEX)','#'+Number(c.embedColor??0x5865F2).toString(16).padStart(6,'0'),TextInputStyle.Short,7)));
      return interaction.showModal(modal);
    }
    if (interaction.isModalSubmit() && interaction.customId.startsWith('ticket:managedetailsmodal:')) {
      const id=interaction.customId.split(':')[2], c=data.tickets[id];
      if(!c||c.guildId!==interaction.guildId) return interaction.reply({content:'❌ Ticket configuration not found.',ephemeral:true});
      if(interaction.user.id!==c.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can edit this.',ephemeral:true});
      const hex=v=>{v=String(v||'').trim().replace(/^#/,'');return /^[0-9a-fA-F]{6}$/.test(v)?parseInt(v,16):null;};
      const name=interaction.fields.getTextInputValue('edit:name').trim(), title=interaction.fields.getTextInputValue('edit:title').trim(), description=interaction.fields.getTextInputValue('edit:description').trim(), color=hex(interaction.fields.getTextInputValue('edit:color')), embedColor=hex(interaction.fields.getTextInputValue('edit:embedcolor'));
      if(!name||!title||!description||color===null||embedColor===null) return interaction.reply({content:'❌ Check the fields and use 6-digit hex colors such as #5865F2.',ephemeral:true});
      Object.assign(c,{name,title,description,color,embedColor}); saveData();
      if(!c.panelGroupId && c.panelChannelId && c.panelMessageId) {
        const ch=await client.channels.fetch(c.panelChannelId).catch(()=>null);
        const msg=ch?.messages?await ch.messages.fetch(c.panelMessageId).catch(()=>null):null;
        if(msg) {
          const embed=new EmbedBuilder().setColor(embedColor).setTitle(title).setDescription(normalizeEmbedMarkdown(description))
            .setFooter({text:c.footerText||'3ST Bot ~ Built for Rivals. United by 3ST.',iconURL:client.user.displayAvatarURL()});
          const btn=new ButtonBuilder().setCustomId('ticket:create:'+id).setLabel(c.buttonLabel||'Open Ticket').setStyle(c.buttonStyle||ButtonStyle.Primary);
          if(c.buttonEmoji) btn.setEmoji(c.buttonEmoji);
          await msg.edit({embeds:[embed],components:[new ActionRowBuilder().addComponents(btn)]}).catch(()=>{});
        }
      }
      return interaction.reply({content:'✅ Ticket details saved. The single-ticket public panel was updated; new tickets will use the updated details. Multi-ticket types use their own ticket embed when opened.',ephemeral:true});
    }
    if (interaction.isButton() && interaction.customId.startsWith('ticket:managecategory:')) {
      const id=interaction.customId.split(':')[2], c=data.tickets[id];
      if(!c||c.guildId!==interaction.guildId) return interaction.reply({content:'❌ Ticket configuration not found.',ephemeral:true});
      if(interaction.user.id!==c.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can edit this.',ephemeral:true});
      const select=new ChannelSelectMenuBuilder().setCustomId('ticket:setupcategory:'+id).setPlaceholder('Choose the new ticket category').setChannelTypes(ChannelType.GuildCategory).setMinValues(1).setMaxValues(1);
      return interaction.reply({content:'Choose the category for future tickets:',components:[new ActionRowBuilder().addComponents(select)],ephemeral:true});
    }
    if (interaction.isButton() && interaction.customId.startsWith('ticket:managetags:')) {
      const id=interaction.customId.split(':')[2], c=data.tickets[id];
      if(!c||c.guildId!==interaction.guildId) return interaction.reply({content:'❌ Ticket configuration not found.',ephemeral:true});
      if(interaction.user.id!==c.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can edit this.',ephemeral:true});
      if (!Array.isArray(c.accessTagIds) && !Array.isArray(c.pingTagIds)) {
        const ids=c.tagIds||(c.tagId?[c.tagId]:[]), types=c.tagTypes||(c.tagType?[c.tagType]:[]);
        c.accessTagIds=c.tagMode==='access'?[...ids]:[]; c.accessTagTypes=c.tagMode==='access'?[...types]:[];
        c.pingTagIds=c.tagMode==='access'?[]:[...ids]; c.pingTagTypes=c.tagMode==='access'?[]:[...types]; saveData();
      }
      const a=new MentionableSelectMenuBuilder().setCustomId('ticket:setaccess:'+id).setPlaceholder('Who gets access only?').setMinValues(0).setMaxValues(25);
      const p=new MentionableSelectMenuBuilder().setCustomId('ticket:setping:'+id).setPlaceholder('Who gets access + mention?').setMinValues(0).setMaxValues(25);
      return interaction.reply({content:'Set these lists separately. Both can be used together; only the second list gets mentioned.',components:[new ActionRowBuilder().addComponents(a),new ActionRowBuilder().addComponents(p)],ephemeral:true});
    }
    if (interaction.isButton() && interaction.customId.startsWith('ticket:setupopen:')) {
      const id=interaction.customId.split(':')[2], config=data.tickets[id];
      if(!config||config.guildId!==interaction.guildId) return interaction.reply({content:'❌ This ticket setup no longer exists.',ephemeral:true});
      if(interaction.user.id!==config.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can configure this.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId(`ticket:setupmodal:${id}`).setTitle('Create Ticket Panel');
      const f=(id,label,placeholder,style=TextInputStyle.Short,required=true,max=256)=>new TextInputBuilder().setCustomId(id).setLabel(label).setPlaceholder(placeholder).setStyle(style).setRequired(required).setMaxLength(max);
      modal.addComponents(
        new ActionRowBuilder().addComponents(f('ticket:name','Ticket name','Tryout Ticket',TextInputStyle.Short,true,80)),
        new ActionRowBuilder().addComponents(f('ticket:color','Ticket color','#5865F2',TextInputStyle.Short,true,7)),
        new ActionRowBuilder().addComponents(f('ticket:embedname','Embed name','Create Tryout Ticket',TextInputStyle.Short,true,256)),
        new ActionRowBuilder().addComponents(f('ticket:embedcolor','Embed color','#5865F2',TextInputStyle.Short,true,7)),
        new ActionRowBuilder().addComponents(f('ticket:description','Ticket description','Explain what this ticket is for...',TextInputStyle.Paragraph,true,1000))
      );
      return interaction.showModal(modal);
    }

    if (interaction.isModalSubmit() && interaction.customId.startsWith('ticket:setupmodal:')) {
      const id=interaction.customId.split(':')[2], config=data.tickets[id];
      if(!config||config.guildId!==interaction.guildId) return interaction.reply({content:'❌ This ticket setup no longer exists.',ephemeral:true});
      const hex=v=>{v=String(v||'').trim().replace(/^#/,'');return /^[0-9a-fA-F]{6}$/.test(v)?parseInt(v,16):null;};
      const name=interaction.fields.getTextInputValue('ticket:name').trim(), color=hex(interaction.fields.getTextInputValue('ticket:color'));
      const title=interaction.fields.getTextInputValue('ticket:embedname').trim(), embedColor=hex(interaction.fields.getTextInputValue('ticket:embedcolor'));
      const description=interaction.fields.getTextInputValue('ticket:description').trim();
      if(!name||color===null||!title||embedColor===null||!description) return interaction.reply({content:'❌ Use 6-digit hex colors like `#5865F2`.',ephemeral:true});
      config.name=name; config.color=color; config.title=title; config.description=description; config.embedColor=embedColor; config.categoryId=null;
      config.accessTagIds=[]; config.accessTagTypes=[]; config.pingTagIds=[]; config.pingTagTypes=[]; saveData();
      const tagSelect=new MentionableSelectMenuBuilder().setCustomId('ticket:setaccess:'+id).setPlaceholder('Who gets access only?').setMinValues(0).setMaxValues(25);
      const pingSelect=new MentionableSelectMenuBuilder().setCustomId('ticket:setping:'+id).setPlaceholder('Who gets access + mention?').setMinValues(0).setMaxValues(25);
      const select=new ChannelSelectMenuBuilder().setCustomId(`ticket:setupcategory:${id}`).setPlaceholder('Select Ticket Category').setChannelTypes(ChannelType.GuildCategory).setMinValues(1).setMaxValues(1);
      const fmt=n=>`#${n.toString(16).padStart(6,'0').toUpperCase()}`;
      return interaction.reply({embeds:[new EmbedBuilder().setColor(embedColor).setTitle('🎟️ Ticket Panel Setup').setDescription(normalizeEmbedMarkdown(`**Ticket name:** ${name}\n**Ticket color:** ${fmt(color)}\n**Embed name:** ${title}\n**Embed color:** ${fmt(embedColor)}\n**Ticket description:** ${description}\n\nChoose access-only users/roles and access+mention users/roles separately. Both lists can be used.`))],components:[new ActionRowBuilder().addComponents(tagSelect),new ActionRowBuilder().addComponents(pingSelect),new ActionRowBuilder().addComponents(select)],ephemeral:true});
    }

    if (interaction.isMentionableSelectMenu() && (interaction.customId.startsWith('ticket:setaccess:') || interaction.customId.startsWith('ticket:setping:'))) {
      const access=interaction.customId.startsWith('ticket:setaccess:'), id=interaction.customId.split(':')[2], config=data.tickets[id];
      if(!config||config.guildId!==interaction.guildId) return interaction.reply({content:'❌ This ticket panel no longer exists.',ephemeral:true});
      if(interaction.user.id!==config.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can configure this.',ephemeral:true});
      const tags=[];
      for(const sid of [...new Set(interaction.values)]) { const role=interaction.guild.roles.cache.get(sid); if(role) tags.push({id:role.id,type:'role'}); else { const user=await client.users.fetch(sid).catch(()=>null); if(user) tags.push({id:user.id,type:'user'}); } }
      const key=access?'access':'ping'; config[key+'TagIds']=tags.map(t=>t.id); config[key+'TagTypes']=tags.map(t=>t.type);
      config.tagIds=[...(config.accessTagIds||[]),...(config.pingTagIds||[])]; config.tagTypes=[...(config.accessTagTypes||[]),...(config.pingTagTypes||[])]; config.tagMode='separate'; saveData();
      return interaction.reply({content:'✅ Saved '+tags.length+' '+(access?'access-only':'access + mention')+' entries. The other list is unchanged.',ephemeral:true});
    }
    if (interaction.isButton() && interaction.customId.startsWith('ticket:tagmode:')) {
      const [, , id, mode] = interaction.customId.split(':');
      const config = data.tickets[id];
      if(!config || config.guildId !== interaction.guildId) return interaction.reply({content:'❌ This ticket setup no longer exists.',ephemeral:true});
      if(interaction.user.id!==config.createdBy && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can configure this.',ephemeral:true});
      if(!['access','ping'].includes(mode)) return interaction.reply({content:'❌ Invalid ticket notification setting.',ephemeral:true});
      config.tagMode = mode;
      saveData();
      if(!config.categoryId){
        const categorySelect = new ChannelSelectMenuBuilder().setCustomId(`ticket:setupcategory:${id}`).setPlaceholder('Select Ticket Category').setChannelTypes(ChannelType.GuildCategory).setMinValues(1).setMaxValues(1);
        return interaction.update({content:mode==='access'?'✅ Access only selected — no user/role mention will be sent. Now select the Ticket Category.':'✅ Access + mention selected. Now select the Ticket Category.',embeds:[],components:[new ActionRowBuilder().addComponents(categorySelect)]});
      }
      const customize = new ButtonBuilder().setCustomId(`ticket:buttonsetup:${id}`).setLabel('Customize Public Button').setEmoji('🎨').setStyle(ButtonStyle.Secondary);
      return interaction.update({content:mode==='access'?'✅ Selected users/roles will see the ticket without being mentioned.':'✅ Selected users/roles will be mentioned and can see the ticket. Now customize the public button.',embeds:[],components:[new ActionRowBuilder().addComponents(customize)]});
    }
    if (interaction.isChannelSelectMenu() && interaction.customId.startsWith('ticket:setupcategory:')) {
      const id=interaction.customId.split(':')[2], config=data.tickets[id];
      if(!config||config.guildId!==interaction.guildId) return interaction.reply({content:'❌ This ticket panel no longer exists.',ephemeral:true});
      if(interaction.user.id!==config.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can configure this.',ephemeral:true});
      const category=interaction.guild.channels.cache.get(interaction.values[0]);
      if(!category||category.type!==ChannelType.GuildCategory) return interaction.reply({content:'❌ Select an existing Discord category.',ephemeral:true});
      config.categoryId=category.id; saveData();
      config.accessTagIds ||= []; config.accessTagTypes ||= []; config.pingTagIds ||= []; config.pingTagTypes ||= [];
       const customize = new ButtonBuilder().setCustomId(`ticket:buttonsetup:${id}`).setLabel('Customize Public Button').setEmoji('🎨').setStyle(ButtonStyle.Secondary);
       return interaction.update({content:'✅ Ticket category saved! Both access lists are saved separately. Now customize the public button label, emoji, and color.',embeds:[],components:[new ActionRowBuilder().addComponents(customize)]});
    }

    if (interaction.isButton() && interaction.customId.startsWith('ticket:buttonsetup:')) {
      const id=interaction.customId.split(':')[2], config=data.tickets[id];
      if(!config||config.guildId!==interaction.guildId) return interaction.reply({content:'❌ This ticket setup no longer exists.',ephemeral:true});
      if(interaction.user.id!==config.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can configure this.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId(`ticket:buttonmodal:${id}`).setTitle('Customize Ticket Button');
      const f=(field,label,placeholder,required,max)=>new TextInputBuilder().setCustomId(field).setLabel(label).setPlaceholder(placeholder).setStyle(TextInputStyle.Short).setRequired(required).setMaxLength(max);
      const field=(id,label,placeholder,value,required,max)=>{const input=new TextInputBuilder().setCustomId(id).setLabel(label).setPlaceholder(placeholder).setStyle(TextInputStyle.Short).setRequired(required).setMaxLength(max);if(String(value||''))input.setValue(String(value).slice(0,max));return input;};
      modal.addComponents(
        new ActionRowBuilder().addComponents(field('ticket:buttonlabel','Button label','Open Ticket',config.buttonLabel||'Open Ticket',true,80)),
        new ActionRowBuilder().addComponents(field('ticket:buttonemoji','Button emoji','🎟️',config.buttonEmoji||'',false,100)),
        new ActionRowBuilder().addComponents(field('ticket:buttoncolor','Button color','Blue, Grey, Green, or Red',config.buttonStyleName||'blue',true,10))
      );
      return interaction.showModal(modal);
    }

    if (interaction.isModalSubmit() && interaction.customId.startsWith('ticket:buttonmodal:')) {
      const id=interaction.customId.split(':')[2], config=data.tickets[id];
      if(!config||config.guildId!==interaction.guildId) return interaction.reply({content:'❌ This ticket setup no longer exists.',ephemeral:true});
      if(interaction.user.id!==config.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can configure this.',ephemeral:true});
      const label=interaction.fields.getTextInputValue('ticket:buttonlabel').trim();
      const emoji=interaction.fields.getTextInputValue('ticket:buttonemoji').trim();
      const colorText=interaction.fields.getTextInputValue('ticket:buttoncolor').trim().toLowerCase();
      const styles={blue:ButtonStyle.Primary,grey:ButtonStyle.Secondary,gray:ButtonStyle.Secondary,green:ButtonStyle.Success,red:ButtonStyle.Danger};
      if(!label||!styles[colorText]) return interaction.reply({content:'❌ Enter a button label and choose Blue, Grey, Green, or Red.',ephemeral:true});
      config.buttonLabel=label;
      config.buttonEmoji=emoji||null;
      config.buttonStyleName=colorText==='gray'?'grey':colorText;
      config.buttonStyle=styles[colorText];
      saveData();
      const buildTicketButton = ticketId => {
        const ticketConfig = data.tickets[ticketId];
        const button = new ButtonBuilder().setCustomId(`ticket:create:${ticketId}`).setLabel(ticketConfig.buttonLabel || 'Open Ticket').setStyle(ticketConfig.buttonStyle || ButtonStyle.Primary);
        if(ticketConfig.buttonEmoji) button.setEmoji(ticketConfig.buttonEmoji);
        return button;
      };
      const buildTicketEmbed = ticketId => {
        const ticketConfig = data.tickets[ticketId];
        const parentGroup = ticketConfig.panelGroupId ? data.ticketPanels[ticketConfig.panelGroupId] : null;
        const embed = new EmbedBuilder().setColor(ticketConfig.embedColor ?? 0x5865F2).setTitle(ticketConfig.title || ticketConfig.name || 'Create Ticket').setDescription(normalizeEmbedMarkdown(ticketConfig.description || 'Open a ticket using the button below.'));
        embed.setFooter({ text: ticketConfig.footerText || parentGroup?.footerText || '3ST Bot ~ Built for Rivals. United by 3ST.', iconURL: client.user.displayAvatarURL() });
        return embed;
      };
      if(!config.panelChannelId) config.panelChannelId=interaction.channel.id;
      const group = config.panelGroupId ? data.ticketPanels[config.panelGroupId] : null;
      let panelMessage;
      if(group) {
        if(!group.ticketIds.includes(id)) group.ticketIds.push(id);
        const configuredIds = group.ticketIds.filter(ticketId => data.tickets[ticketId]?.buttonLabel && data.tickets[ticketId]?.categoryId).slice(0,6);
        const panelEmbed = new EmbedBuilder()
          .setColor(group.embedColor ?? 0x232428)
          .setTitle(group.panelTitle || 'General Support 📬')
          .setDescription(normalizeEmbedMarkdown(group.panelDescription || 'Choose a ticket type below and our team will help you.'))
          .setFooter({ text: group.footerText || '3ST Bot ~ Built for Rivals. United by 3ST.', iconURL: client.user.displayAvatarURL() });
        const panelButtons = configuredIds.map(buildTicketButton);
        const panelRows = [];
        for (let i = 0; i < panelButtons.length; i += 5) panelRows.push(new ActionRowBuilder().addComponents(...panelButtons.slice(i, i + 5)));
        if(!panelButtons.length) return interaction.reply({content:'❌ No configured ticket types found.',ephemeral:true});
        if(group.panelMessageId) {
          const panelChannel = await client.channels.fetch(group.panelChannelId).catch(()=>null);
          panelMessage = panelChannel?.messages ? await panelChannel.messages.fetch(group.panelMessageId).catch(()=>null) : null;
        }
        if(panelMessage) await panelMessage.edit({embeds:[panelEmbed],components:panelRows});
        else {
          const panelChannel = await client.channels.fetch(group.panelChannelId).catch(()=>null);
          if(!panelChannel?.isTextBased()) return interaction.reply({content:'❌ I could not find the channel where this multi-ticket panel should be posted.',ephemeral:true});
          panelMessage = await panelChannel.send({embeds:[panelEmbed],components:panelRows});
          group.panelMessageId = panelMessage.id;
        }
        group.panelChannelId = panelMessage.channelId;
        for(const ticketId of configuredIds) { data.tickets[ticketId].panelMessageId = panelMessage.id; data.tickets[ticketId].panelChannelId = panelMessage.channelId; }
        saveData();
      } else {
        const open=buildTicketButton(id);
        const embed=buildTicketEmbed(id);
        const panelChannel=config.panelChannelId?await client.channels.fetch(config.panelChannelId).catch(()=>null):interaction.channel;
        if(panelChannel?.messages && config.panelMessageId) panelMessage=await panelChannel.messages.fetch(config.panelMessageId).catch(()=>null);
        if(panelMessage) await panelMessage.edit({embeds:[embed],components:[new ActionRowBuilder().addComponents(open)]});
        else {
          if(!panelChannel?.isTextBased()) return interaction.reply({content:'❌ I could not find the channel where this ticket panel should be posted.',ephemeral:true});
          panelMessage=await panelChannel.send({embeds:[embed],components:[new ActionRowBuilder().addComponents(open)]});
          config.panelChannelId=panelMessage.channelId;
          config.panelMessageId=panelMessage.id;
        }
        saveData();
      }
      const configuredCount = group ? group.ticketIds.filter(ticketId => data.tickets[ticketId]?.buttonLabel && data.tickets[ticketId]?.categoryId).length : 5;
      const editPanel = new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId(group ? `ticket:panelsetup:${config.panelGroupId}` : `ticket:panelsetup:${id}`).setLabel('Edit Panel Title, Description & Footer').setEmoji('📝').setStyle(ButtonStyle.Secondary));
      const addMore = group && configuredCount < 6 ? new ActionRowBuilder().addComponents(new ButtonBuilder().setCustomId(`ticket:addtype:${config.panelGroupId}`).setLabel('Add Another Ticket Type').setEmoji('➕').setStyle(ButtonStyle.Secondary)) : null;
      await interaction.reply({content:`✅ Ticket panel created/updated! Button: **${label}** · Color: **${config.buttonStyleName}**.${group?' You can edit the shared embed or add another ticket type below.':' You can edit the embed footer below.'}`,components:addMore?[editPanel,addMore]:[editPanel],ephemeral:true});
      return auditLog(interaction.guild,'🎟️ Ticket Panel Configured',`${interaction.user} configured **${config.name}** with a private ticket category and a ${config.buttonStyleName} button.`,0x5865F2);
    }

    if (interaction.isButton() && interaction.customId.startsWith('ticket:panelsetup:')) {
      const panelId = interaction.customId.split(':')[2];
      const group = data.ticketPanels[panelId];
      const config = data.tickets[panelId];
      const ownerId = group?.createdBy || config?.createdBy;
      const guildId = group?.guildId || config?.guildId;
      if (!ownerId || guildId !== interaction.guildId) return interaction.reply({ content: '❌ This panel setup no longer exists.', ephemeral: true });
      if (interaction.user.id !== ownerId && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the panel creator or Manage Server can edit this.', ephemeral: true });
      const currentTitle = group?.panelTitle || config?.title || 'General Support 📬';
      const currentDescription = group?.panelDescription || config?.description || 'Choose a ticket type below and our team will help you.';
      const currentFooter = group?.footerText || config?.footerText || '3ST Bot ~ Built for Rivals. United by 3ST.';
      const modal = new ModalBuilder().setCustomId(`ticket:panelmodal:${panelId}`).setTitle('Edit Ticket Panel Embed');
      const f = (field, label, value, style, max) => new TextInputBuilder().setCustomId(field).setLabel(label).setValue(String(value).slice(0,max)).setStyle(style).setRequired(true).setMaxLength(max);
      modal.addComponents(
        new ActionRowBuilder().addComponents(f('panel:title', 'Panel title', currentTitle, TextInputStyle.Short, 256)),
        new ActionRowBuilder().addComponents(f('panel:description', 'Panel description', currentDescription, TextInputStyle.Paragraph, 1000)),
        new ActionRowBuilder().addComponents(f('panel:footer', 'Footer text', currentFooter, TextInputStyle.Short, 200))
      );
      return interaction.showModal(modal);
    }

    if (interaction.isModalSubmit() && interaction.customId.startsWith('ticket:panelmodal:')) {
      const panelId = interaction.customId.split(':')[2];
      const group = data.ticketPanels[panelId];
      const config = data.tickets[panelId];
      const ownerId = group?.createdBy || config?.createdBy;
      const guildId = group?.guildId || config?.guildId;
      if (!ownerId || guildId !== interaction.guildId) return interaction.reply({ content: '❌ This panel setup no longer exists.', ephemeral: true });
      if (interaction.user.id !== ownerId && !interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({ content: '❌ Only the panel creator or Manage Server can edit this.', ephemeral: true });
      const title = interaction.fields.getTextInputValue('panel:title').trim();
      const description = interaction.fields.getTextInputValue('panel:description').trim();
      const footerText = interaction.fields.getTextInputValue('panel:footer').trim();
      if (!title || !description || !footerText) return interaction.reply({ content: '❌ Title, description, and footer text cannot be blank.', ephemeral: true });
      if (group) {
        group.panelTitle = title;
        group.panelDescription = description;
        group.footerText = footerText;
      } else {
        config.title = title;
        config.description = description;
        config.footerText = footerText;
      }
      saveData();
      let panelMessage = null;
      const channelId = group?.panelChannelId || config.panelChannelId;
      const messageId = group?.panelMessageId || config.panelMessageId;
      const channel = channelId ? await client.channels.fetch(channelId).catch(() => null) : null;
      if (channel?.messages && messageId) panelMessage = await channel.messages.fetch(messageId).catch(() => null);
      if (panelMessage) {
        const embed = new EmbedBuilder().setColor(group?.embedColor ?? config?.embedColor ?? 0x232428)
          .setTitle(title).setDescription(normalizeEmbedMarkdown(description))
          .setFooter({ text: footerText, iconURL: client.user.displayAvatarURL() });
        await panelMessage.edit({ embeds: [embed] });
      }
      return interaction.reply({ content: '✅ Panel title, description, and footer saved. The bot profile picture is automatically shown beside the footer.', ephemeral: true });
    }

    if (interaction.isButton() && interaction.customId.startsWith('ticket:addtype:')) {
      const groupId=interaction.customId.split(':')[2], group=data.ticketPanels[groupId];
      if(!group||group.guildId!==interaction.guildId) return interaction.reply({content:'❌ This multi-ticket panel setup no longer exists.',ephemeral:true});
      if(interaction.user.id!==group.createdBy&&!interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageGuild)) return interaction.reply({content:'❌ Only the panel creator or Manage Server can add ticket types.',ephemeral:true});
      const configuredCount=group.ticketIds.filter(ticketId=>data.tickets[ticketId]?.buttonLabel&&data.tickets[ticketId]?.categoryId).length;
      if(configuredCount>=6) return interaction.reply({content:'❌ This panel already has 6 ticket types, the current limit.',ephemeral:true});
      const id=`mt-${Date.now().toString(36)}-${Math.random().toString(36).slice(2,7)}`;
      data.tickets[id]={guildId:group.guildId,createdBy:group.createdBy,panelChannelId:group.panelChannelId,panelMessageId:group.panelMessageId,categoryId:null,name:'ticket',color:0x5865F2,title:'Create Ticket',embedColor:0x5865F2,tagId:null,tagType:null,tagIds:[],tagTypes:[],panelGroupId:groupId};
      group.ticketIds.push(id);
      saveData();
      const setupButton=new ButtonBuilder().setCustomId(`ticket:setupopen:${id}`).setLabel('Configure New Ticket Type').setEmoji('🎟️').setStyle(ButtonStyle.Primary);
      return interaction.reply({content:'Configure the next ticket type. It will be added to the same public panel with its own embed, category, tags, button label, emoji, and color.',components:[new ActionRowBuilder().addComponents(setupButton)],ephemeral:true});
    }
    if (interaction.isButton() && interaction.customId.startsWith('ticket:create:')) {
      const id=interaction.customId.split(':')[2], config=data.tickets[id];
      if(!config||config.guildId!==interaction.guildId) return interaction.reply({content:'❌ This ticket panel no longer exists.',ephemeral:true});
      const existing=interaction.guild.channels.cache.find(c=>{ if(c.type!==ChannelType.GuildText||!c.topic?.startsWith('3ST-TICKET:')) return false; const parts=c.topic.split(':'); return parts[1]===interaction.user.id && (!parts[2] || parts[2]===id); });
      if(existing) return interaction.reply({content:`You already have a ticket: ${existing}`,ephemeral:true});
      const category=interaction.guild.channels.cache.get(config.categoryId);
      if (!config.tagIds) config.tagIds = config.tagId ? [config.tagId] : [];
      if (!config.tagTypes) config.tagTypes = config.tagType ? [config.tagType] : [];
      if(!category||category.type!==ChannelType.GuildCategory) return interaction.reply({content:'❌ This panel has no valid ticket category.',ephemeral:true});
      const safeBase=String(config.name||'ticket').toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,'').slice(0,60)||'ticket';
      const safeUser=String(interaction.user.username||interaction.user.id).toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-+|-+$/g,'').slice(0,25)||interaction.user.id;
      const safeName=`${safeBase}-ticket-${safeUser}`.slice(0,95);
      let channel;
      try{ channel=await interaction.guild.channels.create({name:safeName,type:ChannelType.GuildText,parent:category.id,topic:`3ST-TICKET:${interaction.user.id}:${id}`,permissionOverwrites:[
        {id:interaction.guild.roles.everyone.id,deny:[PermissionsBitField.Flags.ViewChannel]},
        {id:interaction.user.id,allow:[PermissionsBitField.Flags.ViewChannel,PermissionsBitField.Flags.SendMessages,PermissionsBitField.Flags.ReadMessageHistory,PermissionsBitField.Flags.AttachFiles]},
        ...((config.tagIds || (config.tagId ? [config.tagId] : [])).filter(tagId => tagId && tagId !== interaction.user.id && tagId !== client.user.id && tagId !== interaction.guild.roles.everyone.id).map((tagId, i) => {
          const savedType = config.tagTypes?.[i] || (config.tagIds?.length === 1 ? config.tagType : null);
          const isRole = savedType ? savedType === 'role' : interaction.guild.roles.cache.has(tagId);
          return { id: tagId, type: isRole ? OverwriteType.Role : OverwriteType.Member, allow: [PermissionsBitField.Flags.ViewChannel, PermissionsBitField.Flags.SendMessages, PermissionsBitField.Flags.ReadMessageHistory, PermissionsBitField.Flags.AttachFiles] };
        })),
        {id:client.user.id,allow:[PermissionsBitField.Flags.ViewChannel,PermissionsBitField.Flags.SendMessages,PermissionsBitField.Flags.ReadMessageHistory,PermissionsBitField.Flags.ManageChannels,PermissionsBitField.Flags.ManageMessages]}
      ]}); }catch(err){console.error('Ticket channel creation error:',err);return interaction.reply({content:'❌ I could not create the ticket. Check Manage Channels and the selected category.',ephemeral:true});}
      const close=new ButtonBuilder().setCustomId('ticket:close').setLabel('Close Ticket').setEmoji('🔒').setStyle(ButtonStyle.Danger);
      const emb=new EmbedBuilder().setColor(config.color).setTitle(config.name).setDescription(normalizeEmbedMarkdown(config.description + `\n\nWelcome ${interaction.user}! A staff member will help you here.\n\nClick **Close Ticket** when you are finished.`)).setFooter({text:config.footerText || (config.panelGroupId ? data.ticketPanels[config.panelGroupId]?.footerText : null) || '3ST Bot ~ Built for Rivals. United by 3ST.', iconURL:client.user.displayAvatarURL()});
      const legacyIds=config.tagIds||(config.tagId?[config.tagId]:[]), legacyTypes=config.tagTypes||(config.tagType?[config.tagType]:[]);
      const pingIds=Array.isArray(config.pingTagIds)?config.pingTagIds:(config.tagMode==='access'?[]:legacyIds);
      const pingTypes=Array.isArray(config.pingTagTypes)?config.pingTagTypes:(config.tagMode==='access'?[]:legacyTypes);
      const tagMentions=pingIds.map((tagId,i)=>pingTypes[i]==='role'?'<@&'+tagId+'>':'<@'+tagId+'>');
      const taggedUsers=pingIds.filter((tagId,i)=>pingTypes[i]==='user');
      const taggedRoles=pingIds.filter((tagId,i)=>pingTypes[i]==='role');
       await channel.send({content:[interaction.user.toString(),...tagMentions].join(' '),embeds:[emb],components:[new ActionRowBuilder().addComponents(close)],allowedMentions:{users:[interaction.user.id,...taggedUsers],roles:taggedRoles}});
      await auditLog(interaction.guild,'🎟️ Ticket Created',`${channel} was created by ${interaction.user}.`,0x57F287,[{name:'Ticket Name',value:config.name},{name:'Ticket Creator',value:`${interaction.user.tag} (${interaction.user.id})`},{name:'Channel',value:`${channel} (${channel.id})`},{name:'Category',value:`${category.name} (${category.id})`}]);
      return interaction.reply({content:`🎟️ ${config.name} created: ${channel}`,ephemeral:true});
    }

    if (interaction.isButton() && interaction.customId==='ticket:close') {
      const topic=interaction.channel?.topic||''; if(!topic.startsWith('3ST-TICKET:')) return interaction.reply({content:'❌ This is not a ticket.',ephemeral:true});
      const topicParts=topic.split(':');
      const ownerId=topicParts[1], ticketConfig=data.tickets[topicParts[2]];
      const selectedIds=[...(ticketConfig?.accessTagIds||[]),...(ticketConfig?.pingTagIds||[]),...(!Array.isArray(ticketConfig?.accessTagIds)&&!Array.isArray(ticketConfig?.pingTagIds)?(ticketConfig?.tagIds||(ticketConfig?.tagId?[ticketConfig.tagId]:[])):[])];
      const selectedTypes=[...(ticketConfig?.accessTagTypes||[]),...(ticketConfig?.pingTagTypes||[]),...(!Array.isArray(ticketConfig?.accessTagIds)&&!Array.isArray(ticketConfig?.pingTagIds)?(ticketConfig?.tagTypes||(ticketConfig?.tagType?[ticketConfig.tagType]:[])):[])];
      const isSelectedUser=selectedIds.some((id,i)=>selectedTypes[i]==='user'&&id===interaction.user.id);
      const isSelectedRole=selectedIds.some((id,i)=>selectedTypes[i]==='role'&&interaction.member?.roles?.cache?.has(id));
      const staff=interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageChannels);
      if(interaction.user.id!==ownerId&&!isSelectedUser&&!isSelectedRole&&!staff) return interaction.reply({content:'❌ Only the ticket creator, selected ticket staff, or Manage Channels staff can close this ticket.',ephemeral:true});
      const modal=new ModalBuilder().setCustomId('ticket:closemodal').setTitle('Close Ticket');
      modal.addComponents(new ActionRowBuilder().addComponents(new TextInputBuilder().setCustomId('ticket:closereason').setLabel('Close reason').setStyle(TextInputStyle.Paragraph).setPlaceholder('Why is this ticket being closed?').setRequired(true).setMaxLength(1000)));
      return interaction.showModal(modal);
    }

    if (interaction.isModalSubmit() && interaction.customId==='ticket:closemodal') {
      const topic=interaction.channel?.topic||''; if(!topic.startsWith('3ST-TICKET:')) return interaction.reply({content:'❌ This is not a ticket.',ephemeral:true});
      const topicParts=topic.split(':');
      const ownerId=topicParts[1], ticketConfig=data.tickets[topicParts[2]];
      const selectedIds=[...(ticketConfig?.accessTagIds||[]),...(ticketConfig?.pingTagIds||[]),...(!Array.isArray(ticketConfig?.accessTagIds)&&!Array.isArray(ticketConfig?.pingTagIds)?(ticketConfig?.tagIds||(ticketConfig?.tagId?[ticketConfig.tagId]:[])):[])];
      const selectedTypes=[...(ticketConfig?.accessTagTypes||[]),...(ticketConfig?.pingTagTypes||[]),...(!Array.isArray(ticketConfig?.accessTagIds)&&!Array.isArray(ticketConfig?.pingTagIds)?(ticketConfig?.tagTypes||(ticketConfig?.tagType?[ticketConfig.tagType]:[])):[])];
      const isSelectedUser=selectedIds.some((id,i)=>selectedTypes[i]==='user'&&id===interaction.user.id);
      const isSelectedRole=selectedIds.some((id,i)=>selectedTypes[i]==='role'&&interaction.member?.roles?.cache?.has(id));
      const staff=interaction.memberPermissions?.has(PermissionsBitField.Flags.ManageChannels);
      if(interaction.user.id!==ownerId&&!isSelectedUser&&!isSelectedRole&&!staff) return interaction.reply({content:'❌ Only the ticket creator, selected ticket staff, or Manage Channels staff can close this ticket.',ephemeral:true});
      const reason=interaction.fields.getTextInputValue('ticket:closereason').trim();
      if(!reason) return interaction.reply({content:'❌ Please enter a close reason.',ephemeral:true});
      const ticket=interaction.channel, category=ticket.parent;
      if (staff) {
        const closerStats = staffStatsFor(interaction.guild.id, interaction.user.id);
        closerStats.ticketsClosed = (closerStats.ticketsClosed || 0) + 1;
        closerStats.lastSeen = Date.now();
        saveData();
      }
      await auditLog(interaction.guild,'🔒 Ticket Closed',`${ticket} was closed by ${interaction.user}.`,0xED4245,[{name:'Closed By',value:`${interaction.user.tag} (${interaction.user.id})`},{name:'Ticket Creator',value:`<@${ownerId}> (${ownerId})`},{name:'Channel',value:`#${ticket.name} (${ticket.id})`},{name:'Category',value:category?`${category.name} (${category.id})`:'Unknown'},{name:'Close Reason',value:truncate(reason||'No reason provided')}]);
      await interaction.reply({content:`🔒 Ticket closed. Reason: **${reason}**`});
      setTimeout(()=>ticket.delete(`Ticket closed by ${interaction.user.tag}: ${reason}`.slice(0,512)).catch(()=>{}),1200);
    }
  } catch(err) {
    console.error('Ticket interaction error:',err);
    if(!interaction.replied&&!interaction.deferred) await interaction.reply({content:'❌ Something went wrong with the ticket.',ephemeral:true}).catch(()=>{});
  }
});

async function startBot() {
  let lockAcquired = false;
  for (let attempt = 0; attempt < 5; attempt++) {
    lockAcquired = await initializeMongoDB();
    if (lockAcquired) break;
    if (attempt < 4) {
      const delay = Math.min(30000, 2000 * Math.pow(2, attempt));
      console.error('[STARTUP] MongoDB/runtime lock unavailable; retrying in ' + delay + 'ms (' + (attempt + 1) + '/5).');
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
  if (!lockAcquired) {
    console.error('[STARTUP] Could not acquire the 3ST runtime lock. Exiting safely.');
    process.exit(1);
    return;
  }
  for (let attempt = 0; attempt < 6; attempt++) {
    try {
      await client.login(TOKEN);
      return;
    } catch (error) {
      const delay = Math.min(30000, 2000 * Math.pow(2, attempt));
      console.error('[STARTUP] Discord login failed: ' + error.message + '. Retry delay: ' + delay + 'ms.');
      if (attempt === 5) {
        await releaseRuntimeLock();
        process.exit(1);
        return;
      }
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
}
startBot().catch(async error => {
  console.error('[STARTUP] Fatal startup error:', error);
  await releaseRuntimeLock();
  process.exit(1);
});