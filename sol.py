import requests
import json
from datetime import datetime, timedelta
import time
import logging
import sys
import os
import traceback
from threading import Thread
import sqlite3
import asyncio
import aiohttp
from collections import defaultdict, deque
import matplotlib.pyplot as plt
import io
import base64

# -----------------------------
# CONFIGURATION LOGGING
# -----------------------------
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

# -----------------------------
# CONFIG - VARIABLES D'ENVIRONNEMENT
# -----------------------------

# Global monitoring control
MONITORING_ACTIVE = True

# Try to load from .env file first
try:
    with open('.env', 'r') as f:
        for line in f:
            if '=' in line and not line.startswith('#'):
                key, value = line.strip().split('=', 1)
                os.environ[key] = value
                logger.info(f"Loaded environment variable: {key}")
except FileNotFoundError:
    logger.info("No .env file found, using system environment variables")

# Database initialization
def init_database():
    conn = sqlite3.connect('wallet_monitor.db')
    cursor = conn.cursor()
    
    # Trades table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            wallet_name TEXT,
            tx_signature TEXT UNIQUE,
            timestamp REAL,
            action TEXT,
            token_symbol TEXT,
            token_address TEXT,
            amount REAL,
            value REAL,
            token_price REAL,
            sol_amount REAL,
            realized_pnl REAL DEFAULT 0,
            entry_price REAL DEFAULT 0
        )
    ''')
    
    # Alerts table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS price_alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            token_address TEXT,
            token_symbol TEXT,
            target_price REAL,
            condition TEXT,
            active BOOLEAN DEFAULT 1,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Portfolio table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS portfolio (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            wallet_name TEXT,
            token_address TEXT,
            token_symbol TEXT,
            amount REAL,
            avg_buy_price REAL,
            first_buy_date TIMESTAMP,
            last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # User settings table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS user_settings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            min_trade_amount REAL DEFAULT 0,
            muted_tokens TEXT DEFAULT '',
            notification_level TEXT DEFAULT 'high',
            daily_report BOOLEAN DEFAULT 1
        )
    ''')
    
    conn.commit()
    conn.close()

init_database()

# Récupération des wallets depuis les variables d'environnement
WALLETS = {}
for i in range(1, 10):
    wallet_addr = os.getenv(f'WALLET_{i}')
    if wallet_addr and wallet_addr.strip():
        WALLETS[f'Wallet{i}'] = wallet_addr.strip()

if not WALLETS:
    logger.warning("No wallets configured. Please set WALLET_1, WALLET_2, etc. environment variables.")

TELEGRAM_BOT_TOKEN = os.getenv('TELEGRAM_BOT_TOKEN')
TELEGRAM_CHAT_ID = os.getenv('TELEGRAM_CHAT_ID')
TRACKER_API_KEY = os.getenv('TRACKER_API_KEY')
SOLANA_RPC = "https://api.mainnet-beta.solana.com"
TRACKER_BASE = "https://data.solanatracker.io"

# Validate required environment variables
required_vars = {
    'TELEGRAM_BOT_TOKEN': TELEGRAM_BOT_TOKEN,
    'TELEGRAM_CHAT_ID': TELEGRAM_CHAT_ID,
    'TRACKER_API_KEY': TRACKER_API_KEY
}

missing_vars = [var for var, value in required_vars.items() if not value]
if missing_vars:
    logger.error(f"Missing required environment variables: {', '.join(missing_vars)}")
    logger.error("Please set these variables in .env file or system environment")
    sys.exit(1)

# Enhanced caches with PnL tracking
wallet_caches = {
    wallet_name: {
        'token_cache': {},
        'transaction_cache': {},
        'last_processed_trades': set(),
        'error_count': 0,
        'last_success': None,
        'portfolio': {},
        'trade_history': deque(maxlen=1000)
    }
    for wallet_name in WALLETS.keys()
}

# Price alert system
active_alerts = {}
user_settings = {
    'min_trade_amount': 0,
    'muted_tokens': set(),
    'notification_level': 'high',
    'daily_report': True
}

# -----------------------------
# DATABASE FUNCTIONS
# -----------------------------

def save_trade_to_db(trade_data):
    """Save trade to database for PnL tracking"""
    conn = sqlite3.connect('wallet_monitor.db')
    cursor = conn.cursor()
    
    try:
        cursor.execute('''
            INSERT OR REPLACE INTO trades 
            (wallet_name, tx_signature, timestamp, action, token_symbol, token_address, amount, value, token_price, sol_amount)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            trade_data['wallet_name'],
            trade_data['tx_signature'],
            trade_data['timestamp'],
            trade_data['action'],
            trade_data['token_symbol'],
            trade_data['token_address'],
            trade_data['amount_traded'],
            trade_data['value'],
            trade_data['token_price'],
            trade_data['sol_amount']
        ))
        
        conn.commit()
    except Exception as e:
        logger.error(f"Error saving trade to DB: {e}")
    finally:
        conn.close()

def update_portfolio(trade_data):
    """Update portfolio holdings"""
    conn = sqlite3.connect('wallet_monitor.db')
    cursor = conn.cursor()
    
    wallet_name = trade_data['wallet_name']
    token_address = trade_data['token_address']
    token_symbol = trade_data['token_symbol']
    amount = trade_data['amount_traded']
    value = trade_data['value']
    
    if trade_data['action'] == 'Buy':
        # Update or insert buy position
        cursor.execute('''
            INSERT INTO portfolio (wallet_name, token_address, token_symbol, amount, avg_buy_price, first_buy_date)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(wallet_name, token_address) 
            DO UPDATE SET 
                amount = amount + ?,
                avg_buy_price = ((avg_buy_price * amount) + (? * ?)) / (amount + ?),
                last_updated = CURRENT_TIMESTAMP
        ''', (wallet_name, token_address, token_symbol, amount, value/amount, datetime.now().timestamp(),
              amount, value, amount, amount))
    
    elif trade_data['action'] == 'Sell':
        # Calculate realized PnL
        cursor.execute('SELECT amount, avg_buy_price FROM portfolio WHERE wallet_name = ? AND token_address = ?', 
                      (wallet_name, token_address))
        result = cursor.fetchone()
        
        if result:
            current_amount, avg_buy_price = result
            sold_value = trade_data['value']
            cost_basis = avg_buy_price * amount
            realized_pnl = sold_value - cost_basis
            
            # Update portfolio
            new_amount = current_amount - amount
            if new_amount <= 0:
                cursor.execute('DELETE FROM portfolio WHERE wallet_name = ? AND token_address = ?', 
                             (wallet_name, token_address))
            else:
                cursor.execute('UPDATE portfolio SET amount = ? WHERE wallet_name = ? AND token_address = ?',
                             (new_amount, wallet_name, token_address))
            
            # Update trade with PnL
            cursor.execute('UPDATE trades SET realized_pnl = ?, entry_price = ? WHERE tx_signature = ?',
                         (realized_pnl, avg_buy_price, trade_data['tx_signature']))
    
    conn.commit()
    conn.close()

def get_portfolio_summary(wallet_name=None):
    """Get portfolio summary"""
    conn = sqlite3.connect('wallet_monitor.db')
    cursor = conn.cursor()
    
    if wallet_name:
        cursor.execute('''
            SELECT token_symbol, SUM(amount), AVG(avg_buy_price) 
            FROM portfolio 
            WHERE wallet_name = ? 
            GROUP BY token_symbol
        ''', (wallet_name,))
    else:
        cursor.execute('''
            SELECT token_symbol, SUM(amount), AVG(avg_buy_price) 
            FROM portfolio 
            GROUP BY token_symbol
        ''')
    
    portfolio = cursor.fetchall()
    conn.close()
    return portfolio

def get_trading_stats(wallet_name=None, days=30):
    """Get trading statistics"""
    conn = sqlite3.connect('wallet_monitor.db')
    cursor = conn.cursor()
    
    since_time = time.time() - (days * 24 * 3600)
    
    if wallet_name:
        cursor.execute('''
            SELECT 
                COUNT(*) as total_trades,
                SUM(CASE WHEN action = 'Buy' THEN 1 ELSE 0 END) as buys,
                SUM(CASE WHEN action = 'Sell' THEN 1 ELSE 0 END) as sells,
                SUM(realized_pnl) as total_pnl,
                AVG(realized_pnl) as avg_pnl,
                SUM(value) as total_volume
            FROM trades 
            WHERE wallet_name = ? AND timestamp > ?
        ''', (wallet_name, since_time))
    else:
        cursor.execute('''
            SELECT 
                COUNT(*) as total_trades,
                SUM(CASE WHEN action = 'Buy' THEN 1 ELSE 0 END) as buys,
                SUM(CASE WHEN action = 'Sell' THEN 1 ELSE 0 END) as sells,
                SUM(realized_pnl) as total_pnl,
                AVG(realized_pnl) as avg_pnl,
                SUM(value) as total_volume
            FROM trades 
            WHERE timestamp > ?
        ''', (since_time,))
    
    stats = cursor.fetchone()
    conn.close()
    return stats

# -----------------------------
# ENHANCED TELEGRAM FUNCTIONS WITH BUTTONS
# -----------------------------

def send_telegram_message(chat_id, message, parse_mode="HTML", reply_markup=None):
    """Envoi de message Telegram avec boutons"""
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": message,
            "parse_mode": parse_mode
        }
        if reply_markup:
            payload["reply_markup"] = reply_markup
            
        response = requests.post(url, json=payload, timeout=15)
        if response.status_code == 200:
            return True
        else:
            logger.error(f"❌ Erreur Telegram: {response.text}")
            return False
    except Exception as e:
        logger.error(f"❌ Impossible d'envoyer message: {e}")
        return False

def create_inline_keyboard(buttons, rows_per_page=3):
    """Create inline keyboard markup"""
    keyboard = []
    row = []
    
    for i, button in enumerate(buttons):
        row.append(button)
        if (i + 1) % rows_per_page == 0:
            keyboard.append(row)
            row = []
    
    if row:
        keyboard.append(row)
    
    return {"inline_keyboard": keyboard}

def create_main_menu():
    """Create main menu buttons"""
    buttons = [
        {"text": "📊 Portfolio", "callback_data": "portfolio"},
        {"text": "📈 Stats", "callback_data": "stats"},
        {"text": "🔔 Alerts", "callback_data": "alerts"},
        {"text": "⚙️ Settings", "callback_data": "settings"},
        {"text": "👛 Wallets", "callback_data": "wallets"},
        {"text": "🔄 Status", "callback_data": "status"}
    ]
    return create_inline_keyboard(buttons, 2)

def create_portfolio_menu():
    """Create portfolio menu"""
    buttons = [
        {"text": "📋 Overview", "callback_data": "portfolio_overview"},
        {"text": "📈 PnL Report", "callback_data": "pnl_report"},
        {"text": "💹 Performance", "callback_data": "performance"},
        {"text": "🔙 Back", "callback_data": "main_menu"}
    ]
    return create_inline_keyboard(buttons, 2)

def create_stats_menu():
    """Create stats menu"""
    buttons = [
        {"text": "📊 Trading Stats", "callback_data": "trading_stats"},
        {"text": "📈 Win Rate", "callback_data": "win_rate"},
        {"text": "💰 Volume", "callback_data": "volume_stats"},
        {"text": "🔙 Back", "callback_data": "main_menu"}
    ]
    return create_inline_keyboard(buttons, 2)

def create_alerts_menu():
    """Create alerts menu"""
    buttons = [
        {"text": "➕ Add Alert", "callback_data": "add_alert"},
        {"text": "📋 My Alerts", "callback_data": "my_alerts"},
        {"text": "🎯 Price Alerts", "callback_data": "price_alerts"},
        {"text": "🔙 Back", "callback_data": "main_menu"}
    ]
    return create_inline_keyboard(buttons, 2)

def create_settings_menu():
    """Create settings menu"""
    buttons = [
        {"text": "💰 Min Trade", "callback_data": "set_min_trade"},
        {"text": "🔕 Mute Tokens", "callback_data": "mute_tokens"},
        {"text": "📱 Notifications", "callback_data": "notification_settings"},
        {"text": "🔙 Back", "callback_data": "main_menu"}
    ]
    return create_inline_keyboard(buttons, 2)

def send_telegram_notification(message, reply_markup=None):
    """Envoi de notification au chat principal"""
    return send_telegram_message(TELEGRAM_CHAT_ID, message, reply_markup=reply_markup)

def check_telegram_commands():
    """Vérifie les commandes Telegram en arrière-plan"""
    last_update_id = 0
    
    while True:
        try:
            if not MONITORING_ACTIVE:
                time.sleep(10)
                continue
                
            url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
            params = {
                'offset': last_update_id + 1,
                'timeout': 20
            }
            
            response = requests.get(url, params=params, timeout=25)
            if response.status_code == 200:
                data = response.json()
                if data['ok'] and data['result']:
                    for update in data['result']:
                        last_update_id = update['update_id']
                        if 'callback_query' in update:
                            process_callback_query(update['callback_query'])
                        elif 'message' in update:
                            process_telegram_command(update)
            time.sleep(2)
                        
        except Exception as e:
            logger.error(f"❌ Erreur vérification commandes: {e}")
            time.sleep(10)

def process_callback_query(callback_query):
    """Process callback queries from buttons"""
    try:
        chat_id = callback_query['message']['chat']['id']
        data = callback_query['data']
        message_id = callback_query['message']['message_id']
        
        # Vérifier que c'est bien vous
        if str(chat_id) != TELEGRAM_CHAT_ID:
            send_telegram_message(chat_id, "🚫 Accès refusé - Unauthorized")
            return
        
        # Answer callback query
        requests.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery", 
                     json={"callback_query_id": callback_query['id']})
        
        # Process different callback actions
        if data == "main_menu":
            show_main_menu(chat_id, message_id)
        elif data == "portfolio":
            show_portfolio_menu(chat_id, message_id)
        elif data == "stats":
            show_stats_menu(chat_id, message_id)
        elif data == "alerts":
            show_alerts_menu(chat_id, message_id)
        elif data == "settings":
            show_settings_menu(chat_id, message_id)
        elif data == "wallets":
            list_wallets(chat_id, message_id)
        elif data == "status":
            send_status(chat_id, message_id)
        elif data == "portfolio_overview":
            show_portfolio_overview(chat_id, message_id)
        elif data == "pnl_report":
            show_pnl_report(chat_id, message_id)
        elif data == "performance":
            show_performance(chat_id, message_id)
        elif data == "trading_stats":
            show_trading_stats(chat_id, message_id)
        elif data == "win_rate":
            show_win_rate(chat_id, message_id)
        elif data == "volume_stats":
            show_volume_stats(chat_id, message_id)
        elif data == "add_alert":
            add_price_alert_interactive(chat_id, message_id)
        elif data == "my_alerts":
            show_my_alerts(chat_id, message_id)
        elif data == "price_alerts":
            show_price_alerts_menu(chat_id, message_id)
        elif data == "set_min_trade":
            set_min_trade_interactive(chat_id, message_id)
        elif data == "mute_tokens":
            mute_tokens_interactive(chat_id, message_id)
        elif data == "notification_settings":
            notification_settings_interactive(chat_id, message_id)
            
    except Exception as e:
        logger.error(f"Error processing callback: {e}")

def show_main_menu(chat_id, message_id=None):
    """Show main menu"""
    menu_text = "🤖 <b>SOLANA WALLET MONITOR - MAIN MENU</b>\n\nChoose an option:"
    markup = create_main_menu()
    
    if message_id:
        # Edit existing message
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
        payload = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": menu_text,
            "parse_mode": "HTML",
            "reply_markup": markup
        }
        requests.post(url, json=payload)
    else:
        # Send new message
        send_telegram_message(chat_id, menu_text, reply_markup=markup)

def show_portfolio_menu(chat_id, message_id):
    """Show portfolio menu"""
    menu_text = "📊 <b>PORTFOLIO MANAGEMENT</b>\n\nChoose an option:"
    markup = create_portfolio_menu()
    
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": menu_text,
        "parse_mode": "HTML",
        "reply_markup": markup
    }
    requests.post(url, json=payload)

def show_stats_menu(chat_id, message_id):
    """Show stats menu"""
    menu_text = "📈 <b>TRADING STATISTICS</b>\n\nChoose an option:"
    markup = create_stats_menu()
    
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": menu_text,
        "parse_mode": "HTML",
        "reply_markup": markup
    }
    requests.post(url, json=payload)

def show_alerts_menu(chat_id, message_id):
    """Show alerts menu"""
    menu_text = "🔔 <b>ALERTS MANAGEMENT</b>\n\nChoose an option:"
    markup = create_alerts_menu()
    
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": menu_text,
        "parse_mode": "HTML",
        "reply_markup": markup
    }
    requests.post(url, json=payload)

def show_settings_menu(chat_id, message_id):
    """Show settings menu"""
    menu_text = "⚙️ <b>SETTINGS</b>\n\nChoose an option:"
    markup = create_settings_menu()
    
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    payload = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": menu_text,
        "parse_mode": "HTML",
        "reply_markup": markup
    }
    requests.post(url, json=payload)

# -----------------------------
# ENHANCED PORTFOLIO FUNCTIONS
# -----------------------------

def show_portfolio_overview(chat_id, message_id):
    """Show portfolio overview"""
    portfolio = get_portfolio_summary()
    
    if not portfolio:
        text = "📭 <b>PORTFOLIO OVERVIEW</b>\n\nNo holdings found."
    else:
        text = "📊 <b>PORTFOLIO OVERVIEW</b>\n\n"
        total_value = 0
        
        for token, amount, avg_price in portfolio:
            current_price = get_token_price(token)['price']
            current_value = amount * current_price
            total_value += current_value
            pnl = current_value - (amount * avg_price)
            pnl_percent = (pnl / (amount * avg_price)) * 100 if avg_price > 0 else 0
            
            text += f"<b>{token}</b>\n"
            text += f"Amount: {amount:,.2f}\n"
            text += f"Avg Price: ${avg_price:.6f}\n"
            text += f"Current: ${current_price:.6f}\n"
            text += f"PnL: ${pnl:+.2f} ({pnl_perc
