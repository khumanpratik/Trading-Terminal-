import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

class Config:
    # Interactive API
    INTERACTIVE_API_KEY = os.getenv('XTS_INTERACTIVE_API_KEY')
    INTERACTIVE_API_SECRET = os.getenv('XTS_INTERACTIVE_API_SECRET')
    INTERACTIVE_BASE_URL = os.getenv('XTS_INTERACTIVE_BASE_URL')

    # Market Data API
    MARKET_DATA_API_KEY = os.getenv('XTS_MARKET_DATA_API_KEY')
    MARKET_DATA_API_SECRET = os.getenv('XTS_MARKET_DATA_API_SECRET')
    MARKET_DATA_BASE_URL = os.getenv('XTS_MARKET_DATA_BASE_URL')

    # Supabase
    SUPABASE_URL = os.getenv('SUPABASE_URL')
    SUPABASE_KEY = os.getenv('SUPABASE_KEY')

    # Common
    SOURCE = os.getenv('XTS_SOURCE', 'WEB')

    @classmethod
    def validate(cls):
        """Check if essential credentials are provided."""
        missing = []
        if not cls.INTERACTIVE_API_KEY: missing.append("XTS_INTERACTIVE_API_KEY")
        if not cls.INTERACTIVE_API_SECRET: missing.append("XTS_INTERACTIVE_API_SECRET")
        # Add others as needed, but some might be optional depending on use case
        
        if missing:
            print(f"Warning: Missing environment variables: {', '.join(missing)}")
            return False
        return True
