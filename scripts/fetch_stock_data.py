import os
import sys
import pandas as pd
import yfinance as yf
from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
import logging
import time

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class YahooStockPipeline:
    def __init__(self):
        
        self.stock_symbols = os.getenv('STOCK_SYMBOLS', 'AAPL,MSFT,GOOGL').split(',')
        self.data_days_history = int(os.getenv('DATA_DAYS_HISTORY', '5'))
        
        # Database connection
        db_user = os.getenv('POSTGRES_USER', 'stock_user')
        db_password = os.getenv('POSTGRES_PASSWORD', 'stock_pass')
        db_host = os.getenv('POSTGRES_HOST', 'postgres')
        db_port = os.getenv('POSTGRES_PORT', '5432')
        db_name = os.getenv('POSTGRES_DB', 'stock_data')
        
        self.db_connection_string = (
            f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
        )
        
        logger.info(f"Pipeline initialized with symbols: {', '.join(self.stock_symbols)}")
    
    def fetch_stock_data(self, symbol: str):
        """Fetch stock data from Yahoo Finance."""
        try:
            logger.info(f"Fetching data for {symbol}")
            
            # Create ticker object
            ticker = yf.Ticker(symbol)
            
            # Calculate date range
            end_date = datetime.now()
            start_date = end_date - timedelta(days=self.data_days_history)
            
            # Fetch historical data
            hist_data = ticker.history(
                start=start_date.strftime('%Y-%m-%d'),
                end=end_date.strftime('%Y-%m-%d'),
                interval='1d'
            )
            
            if hist_data.empty:
                logger.warning(f"No data for {symbol}")
                return None
            
            # Reset index to make Date a column
            hist_data = hist_data.reset_index()
            
            # Rename columns
            hist_data = hist_data.rename(columns={
                'Date': 'timestamp',
                'Open': 'open_price',
                'High': 'high_price',
                'Low': 'low_price',
                'Close': 'close_price',
                'Volume': 'volume'
            })
            
            # Add symbol column
            hist_data['symbol'] = symbol
            
            # Convert timestamp
            hist_data['timestamp'] = pd.to_datetime(hist_data['timestamp'])
            
            logger.info(f"Fetched {len(hist_data)} days of data for {symbol}")
            return hist_data[['symbol', 'timestamp', 'open_price', 'high_price', 'low_price', 'close_price', 'volume']]
            
        except Exception as e:
            logger.error(f"Error fetching {symbol}: {str(e)}")
            return None
    
    def update_database(self, df):
        
        if df is None or df.empty:
            return 0
        
        try:
            engine = create_engine(self.db_connection_string)
            
            # SQLAlchemy 2.0: Use connection in a context manager
            with engine.begin() as conn:  # This automatically commits/rolls back
                # Create table if not exists
                conn.execute(text("""
                    CREATE TABLE IF NOT EXISTS stock_prices (
                        id SERIAL PRIMARY KEY,
                        symbol VARCHAR(10) NOT NULL,
                        timestamp TIMESTAMP NOT NULL,
                        open_price DECIMAL(15, 4),
                        high_price DECIMAL(15, 4),
                        low_price DECIMAL(15, 4),
                        close_price DECIMAL(15, 4),
                        volume BIGINT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        UNIQUE(symbol, timestamp)
                    )
                """))
                
                inserted_count = 0
                
                # Insert data with conflict handling
                for _, row in df.iterrows():
                    # Use ON CONFLICT DO UPDATE to handle duplicates
                    upsert_sql = text("""
                        INSERT INTO stock_prices 
                        (symbol, timestamp, open_price, high_price, low_price, close_price, volume)
                        VALUES (:symbol, :timestamp, :open_price, :high_price, :low_price, :close_price, :volume)
                        ON CONFLICT (symbol, timestamp) 
                        DO UPDATE SET
                            open_price = EXCLUDED.open_price,
                            high_price = EXCLUDED.high_price,
                            low_price = EXCLUDED.low_price,
                            close_price = EXCLUDED.close_price,
                            volume = EXCLUDED.volume
                        WHERE stock_prices.timestamp = EXCLUDED.timestamp
                    """)
                    
                    result = conn.execute(upsert_sql, {
                        'symbol': row['symbol'],
                        'timestamp': row['timestamp'],
                        'open_price': float(row['open_price']) if pd.notna(row['open_price']) else None,
                        'high_price': float(row['high_price']) if pd.notna(row['high_price']) else None,
                        'low_price': float(row['low_price']) if pd.notna(row['low_price']) else None,
                        'close_price': float(row['close_price']) if pd.notna(row['close_price']) else None,
                        'volume': int(row['volume']) if pd.notna(row['volume']) else None
                    })
                    
                    # Check if row was inserted (not updated)
                    if result.rowcount == 1:
                        inserted_count += 1
            
            logger.info(f"✓ Updated database - {inserted_count} new records inserted")
            return inserted_count
            
        except Exception as e:
            logger.error(f"✗ Database error: {str(e)}")
            import traceback
            traceback.print_exc()
            return 0
    
    def run_pipeline(self):
        """Run the complete pipeline."""
        total_inserted = 0
        
        logger.info("=" * 60)
        logger.info("STARTING YAHOO FINANCE")
        logger.info("=" * 60)
        
        for i, symbol in enumerate(self.stock_symbols):
            symbol = symbol.strip()
            if not symbol:
                continue
            
            # Small delay between requests
            if i > 0:
                time.sleep(2)
            
            try:
                # Fetch data
                df = self.fetch_stock_data(symbol)
                if df is None:
                    logger.warning(f"⚠ No data for {symbol}")
                    continue
                
                # Update database
                inserted = self.update_database(df)
                total_inserted += inserted
                
                if inserted > 0:
                    logger.info(f"Successfully processed {symbol} ({inserted} new records)")
                else:
                    logger.info(f"ℹ Data for {symbol} already up to date")
                    
            except Exception as e:
                logger.error(f"Failed to process {symbol}: {str(e)}")
        
        # Summary
        logger.info("=" * 60)
        logger.info("PIPELINE COMPLETE")
        logger.info("=" * 60)
        logger.info(f"Total symbols processed: {len(self.stock_symbols)}")
        logger.info(f"Total new records inserted: {total_inserted}")
        logger.info("=" * 60)
        
        return total_inserted > 0

def main():
    """Main entry point."""
    try:
        pipeline = YahooStockPipeline()
        success = pipeline.run_pipeline()
        
        if success:
            logger.info("Pipeline completed successfully")
            sys.exit(0)
        else:
            logger.info("ℹ Pipeline completed - all data already up to date")
            sys.exit(0)  # Not an error if data is already current
            
    except Exception as e:
        logger.error(f"Pipeline failed: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()