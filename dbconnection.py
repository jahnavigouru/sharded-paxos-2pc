
import sqlite3
import os
import threading
import time

class DBConnection:
    def __init__(self, db_path='2pc.db', timeout: float = 1.0):
        self.db_path = db_path
        self.timeout = timeout
        self.conn = None
        self.lock = threading.RLock()
        

        if os.path.exists(db_path + '-journal'):
            try:
                os.remove(db_path + '-journal')
            except:
                pass
        if os.path.exists(db_path + '-wal'):
            try:
                os.remove(db_path + '-wal')
            except:
                pass
        
        self._initialize_db()
    
    def _initialize_db(self):
        with self.lock:


            max_retries = 3
            for retry in range(max_retries):
                try:

                    self.conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=2.0)
                    break
                except sqlite3.OperationalError as e:
                    if 'locked' in str(e).lower() and retry < max_retries - 1:

                        time.sleep(0.3 * (retry + 1))

                        if os.path.exists(self.db_path + '-journal'):
                            try:
                                os.remove(self.db_path + '-journal')
                            except:
                                pass
                        if os.path.exists(self.db_path + '-wal'):
                            try:
                                os.remove(self.db_path + '-wal')
                            except:
                                pass
                        continue
                    raise
            

            self.conn.execute('PRAGMA busy_timeout = 2000')
            self.conn.execute('PRAGMA synchronous = OFF')
            self.conn.execute('PRAGMA temp_store = MEMORY')
            self.conn.execute('PRAGMA cache_size = -20000')

            self.conn.execute('PRAGMA journal_mode = DELETE')
            self._create_table()
            self._recover_from_wal()
    
    def _create_table(self):
        cursor = self.conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS "2pc_accounts" (
                id INTEGER PRIMARY KEY,
                balance INTEGER NOT NULL,
                locked INTEGER NOT NULL DEFAULT 0
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS wal_log (
                seq INTEGER,
                sender INTEGER,
                receiver INTEGER,
                amount INTEGER,
                phase TEXT,
                PRIMARY KEY(seq, phase)
            )
        ''')
        self.conn.commit()
        cursor.close()
    
    def init_accounts(self, accounts):
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:


                cursor.execute('BEGIN TRANSACTION')

                cursor.executemany('''
                    INSERT INTO "2pc_accounts" (id, balance, locked)
                    VALUES (?, ?, 0)
                ''', accounts)
                cursor.execute('COMMIT')
            except sqlite3.OperationalError as e:

                if 'locked' in str(e).lower():
                    self.conn.rollback()
                    for retry in range(3):
                        time.sleep(0.1 * (retry + 1))
                        try:

                            chunk_size = 500
                            for i in range(0, len(accounts), chunk_size):
                                chunk = accounts[i:i + chunk_size]
                                cursor.executemany('''
                                    INSERT OR REPLACE INTO "2pc_accounts" (id, balance, locked)
                                    VALUES (?, ?, 0)
                                ''', chunk)
                            self.conn.commit()
                            break
                        except sqlite3.OperationalError:
                            self.conn.rollback()
                    else:
                        raise
                else:
                    raise
            finally:
                cursor.close()
    
    def are_accounts_unlocked(self, sender_id, receiver_id):
        with self.lock:
            if not self.conn:
                return False
            cursor = self.conn.cursor()

            if sender_id == receiver_id:
                cursor.execute('SELECT locked FROM "2pc_accounts" WHERE id = ?', (sender_id,))
                result = cursor.fetchone()
                cursor.close()
                return result is not None and result[0] == 0
            
            cursor.execute('''
                SELECT id, locked FROM "2pc_accounts" WHERE id IN (?, ?)
            ''', (sender_id, receiver_id))
            results = cursor.fetchall()
            cursor.close()
            if len(results) != 2:
                return False
            account_locks = {account_id: locked for account_id, locked in results}
            return account_locks.get(sender_id, 1) == 0 and account_locks.get(receiver_id, 1) == 0
    
    def is_account_unlocked(self, account_id):
        """Check if a single account is unlocked"""
        with self.lock:
            if not self.conn:
                return False
            cursor = self.conn.cursor()
            cursor.execute('SELECT locked FROM "2pc_accounts" WHERE id = ?', (account_id,))
            result = cursor.fetchone()
            cursor.close()
            return result is not None and result[0] == 0
    
    def lock_account(self, account_id):
        """Lock a single account"""
        if account_id is None:
            return
        if type(account_id) is not int:
            return
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:
                cursor.execute("BEGIN")
                cursor.execute('SELECT id FROM "2pc_accounts" WHERE id = ?', (account_id,))
                if not cursor.fetchone():
                    cursor.close()
                    return
                cursor.execute('UPDATE "2pc_accounts" SET locked = 1 WHERE id = ?', (account_id,))
                cursor.execute("COMMIT")
            except Exception as e:
                raise
            finally:
                cursor.close()
    
    def lock_accounts(self, sender_id, receiver_id):
        if sender_id is None or receiver_id is None:
            return
        if type(sender_id) is not int or type(receiver_id) is not int:
            return
        
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:
                cursor.execute("BEGIN")

                if sender_id == receiver_id:
                    cursor.execute('SELECT id FROM "2pc_accounts" WHERE id = ?', (sender_id,))
                    if not cursor.fetchone():
                        cursor.close()
                        return
                else:
                    cursor.execute('SELECT id FROM "2pc_accounts" WHERE id IN (?, ?)', (sender_id, receiver_id))
                    results = cursor.fetchall()
                    if len(results) < 2:
                        cursor.close()
                        return
                
                cursor.execute('''
                    UPDATE "2pc_accounts" SET locked = 1 WHERE id IN (?, ?)
                ''', (sender_id, receiver_id))
                cursor.execute("COMMIT")
            except Exception as e:
                raise
            finally:
                cursor.close()
    
    def get_balance(self, account_id):
        if account_id is None:
            return None
        if type(account_id) is not int:
            return None
        with self.lock:
            if not self.conn:
                return None
            cursor = self.conn.cursor()
            cursor.execute('''
                SELECT balance FROM "2pc_accounts" WHERE id = ?
            ''', (account_id,))
            result = cursor.fetchone()
            cursor.close()
            return result[0] if result else None
    
    def check_sender_unlocked_and_balance(self, sender_id, amount):
        with self.lock:
            if not self.conn:
                return None, None, False
            cursor = self.conn.cursor()
            cursor.execute('SELECT locked, balance FROM "2pc_accounts" WHERE id = ?', (sender_id,))
            result = cursor.fetchone()
            cursor.close()
            if not result:
                return None, None, False
            locked, balance = result
            sender_unlocked = locked == 0
            has_sufficient_balance = balance is not None and balance >= amount
            return sender_unlocked, balance, has_sufficient_balance
    
    def update_balance(self, sender_id, receiver_id, amount):
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            cursor.execute("BEGIN")
            cursor.execute('''
                UPDATE "2pc_accounts" SET balance = balance - ? WHERE id = ?
            ''', (amount, sender_id))
            cursor.execute('''
                UPDATE "2pc_accounts" SET balance = balance + ? WHERE id = ?
            ''', (amount, receiver_id))
            cursor.execute("COMMIT")
            cursor.close()
    
    def unlock_accounts(self, sender_id, receiver_id):
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            cursor.execute("BEGIN")
            cursor.execute('''
                UPDATE "2pc_accounts" SET locked = 0 WHERE id IN (?, ?)
            ''', (sender_id, receiver_id))
            cursor.execute("COMMIT")
            cursor.close()
    
    def debit_account(self, account_id, amount):
        """Debit (subtract) amount from a single account"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            cursor.execute("BEGIN")
            cursor.execute('UPDATE "2pc_accounts" SET balance = balance - ? WHERE id = ?', (amount, account_id))
            cursor.execute("COMMIT")
            cursor.close()
    
    def credit_account(self, account_id, amount):
        """Credit (add) amount to a single account"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            cursor.execute("BEGIN")
            cursor.execute('UPDATE "2pc_accounts" SET balance = balance + ? WHERE id = ?', (amount, account_id))
            cursor.execute("COMMIT")
            cursor.close()
    
    def unlock_account(self, account_id):
        """Unlock a single account"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            cursor.execute("BEGIN")
            cursor.execute('UPDATE "2pc_accounts" SET locked = 0 WHERE id = ?', (account_id,))
            cursor.execute("COMMIT")
            cursor.close()
    
    def get_accounts(self, account_ids=None):
        """Get account information (id, balance, locked) for specified accounts or all accounts"""
        with self.lock:
            if not self.conn:
                return []
            cursor = self.conn.cursor()
            
            if account_ids and len(account_ids) > 0:
                if isinstance(account_ids, (list, tuple)):
                    account_ids = list(account_ids)
                else:
                    account_ids = [account_ids]
                placeholders = ','.join(['?'] * len(account_ids))
                cursor.execute(f'SELECT id, balance, locked FROM "2pc_accounts" WHERE id IN ({placeholders}) ORDER BY id', account_ids)
            else:
                cursor.execute('SELECT id, balance, locked FROM "2pc_accounts" ORDER BY id')
            
            results = cursor.fetchall()
            cursor.close()
            return results
    
    def get_connection(self):
        return self.conn
    
    def close(self):
        with self.lock:
            if self.conn:
                self.conn.close()
                self.conn = None
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
    
    def append_wal(self, seq, sender, receiver, amount, phase):
        """Insert a WAL record before executing state changes"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:
                cursor.execute('''
                    INSERT OR REPLACE INTO wal_log (seq, sender, receiver, amount, phase)
                    VALUES (?, ?, ?, ?, ?)
                ''', (seq, sender, receiver, amount, phase))
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()
                raise
            finally:
                cursor.close()
    
    def get_wal_entries(self, seq):
        """Get all WAL entries for a given sequence number"""
        with self.lock:
            if not self.conn:
                return []
            cursor = self.conn.cursor()
            cursor.execute('''
                SELECT seq, sender, receiver, amount, phase
                FROM wal_log
                WHERE seq = ?
                ORDER BY phase
            ''', (seq,))
            results = cursor.fetchall()
            cursor.close()
            return results
    
    def get_all_wal_entries(self):
        """Get all WAL entries grouped by sequence number"""
        with self.lock:
            if not self.conn:
                return []
            cursor = self.conn.cursor()
            cursor.execute('''
                SELECT seq, sender, receiver, amount, phase
                FROM wal_log
                ORDER BY seq, phase
            ''')
            results = cursor.fetchall()
            cursor.close()
            return results
    
    def rollback_using_wal(self, seq):
        """Undo PREPARE-phase changes using WAL entries"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:

                cursor.execute('''
                    SELECT sender, receiver, amount, phase
                    FROM wal_log
                    WHERE seq = ? AND phase = 'prepare'
                ''', (seq,))
                prepare_entries = cursor.fetchall()
                


                for sender, receiver, amount, phase in prepare_entries:
                    if sender is not None:

                        cursor.execute('SELECT id FROM "2pc_accounts" WHERE id = ?', (sender,))
                        if cursor.fetchone():

                            cursor.execute('''
                                UPDATE "2pc_accounts"
                                SET balance = balance + ?
                                WHERE id = ?
                            ''', (amount, sender))
                    



                
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()
                raise
            finally:
                cursor.close()
    
    def clear_wal(self, seq):
        """Delete WAL rows for a given sequence number"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:
                cursor.execute('DELETE FROM wal_log WHERE seq = ?', (seq,))
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()
                raise
            finally:
                cursor.close()
    
    def clear_all_wal(self):
        """Delete all WAL rows (for system reset)"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:
                cursor.execute('DELETE FROM wal_log')
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()
                raise
            finally:
                cursor.close()
    
    def unlock_all_accounts(self):
        """Unlock all accounts (for system reset)"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:
                cursor.execute('UPDATE "2pc_accounts" SET locked = 0')
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()
                raise
            finally:
                cursor.close()
    
    def upsert_account(self, account_id, balance, locked):
        """Insert or update an account (UPSERT pattern)"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:

                cursor.execute('''
                    INSERT OR REPLACE INTO "2pc_accounts" (id, balance, locked)
                    VALUES (?, ?, ?)
                ''', (account_id, balance, locked))
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()
                print(f"Warning: Error upserting account {account_id}: {e}")
                raise
            finally:
                cursor.close()
    
    def delete_account(self, account_id):
        """Delete an account from the database"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:
                cursor.execute('DELETE FROM "2pc_accounts" WHERE id = ?', (account_id,))
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()
                print(f"Warning: Error deleting account {account_id}: {e}")
                raise
            finally:
                cursor.close()
    
    def _recover_from_wal(self):
        """Recovery logic: process all WAL entries on node restart"""
        with self.lock:
            if not self.conn:
                return
            cursor = self.conn.cursor()
            try:

                cursor.execute('''
                    SELECT seq, sender, receiver, amount, phase
                    FROM wal_log
                    ORDER BY seq, phase
                ''')
                all_entries = cursor.fetchall()
                
                if not all_entries:
                    cursor.close()
                    return
                

                wal_by_seq = {}
                for seq, sender, receiver, amount, phase in all_entries:
                    if seq not in wal_by_seq:
                        wal_by_seq[seq] = {}
                    wal_by_seq[seq][phase] = (sender, receiver, amount)
                

                for seq in sorted(wal_by_seq.keys()):
                    phases = wal_by_seq[seq]
                    has_prepare = 'prepare' in phases
                    has_commit = 'commit' in phases
                    
                    if has_prepare and has_commit:

                        sender, receiver, amount = phases['commit']
                        if sender is not None and receiver is not None and amount is not None:

                            cursor.execute('SELECT id FROM "2pc_accounts" WHERE id IN (?, ?)', (sender, receiver))
                            results = cursor.fetchall()
                            account_ids = {row[0] for row in results}
                            


                            if receiver in account_ids:
                                cursor.execute('''
                                    UPDATE "2pc_accounts"
                                    SET balance = balance + ?
                                    WHERE id = ?
                                ''', (amount, receiver))

                        cursor.execute('DELETE FROM wal_log WHERE seq = ?', (seq,))
                    elif has_prepare and not has_commit:

                        sender, receiver, amount = phases['prepare']
                        if sender is not None and amount is not None:

                            cursor.execute('SELECT id FROM "2pc_accounts" WHERE id = ?', (sender,))
                            if cursor.fetchone():

                                cursor.execute('''
                                    UPDATE "2pc_accounts"
                                    SET balance = balance + ?
                                    WHERE id = ?
                                ''', (amount, sender))

                        cursor.execute('DELETE FROM wal_log WHERE seq = ?', (seq,))
                    elif has_commit and not has_prepare:


                        cursor.execute('DELETE FROM wal_log WHERE seq = ?', (seq,))
                    


                    if has_prepare:
                        sender, receiver, amount = phases['prepare']
                    elif has_commit:
                        sender, receiver, amount = phases['commit']
                    else:
                        sender, receiver, amount = None, None, None
                    
                    if sender is not None:
                        cursor.execute('UPDATE "2pc_accounts" SET locked = 0 WHERE id = ?', (sender,))
                    if receiver is not None:
                        cursor.execute('UPDATE "2pc_accounts" SET locked = 0 WHERE id = ?', (receiver,))
                
                self.conn.commit()
            except Exception as e:
                self.conn.rollback()

                print(f"WAL recovery error: {e}")
            finally:
                cursor.close()
