import logging
import google.generativeai as genai
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from core.config import settings

logger = logging.getLogger(__name__)

# Initialize the Gemini SDK if a key is provided
if settings.GEMINI_API_KEY and settings.GEMINI_API_KEY != "mock-api-key-replace-me":
    logger.info("Initializing Gemini API Client...")
    genai.configure(api_key=settings.GEMINI_API_KEY)
else:
    logger.warning("No valid GEMINI_API_KEY found. LLM calls will fail until configured.")

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=2, max=10),
    retry=retry_if_exception_type(Exception),
    reraise=True
)
def call_gemini_with_retry(prompt: str) -> str:
    """
    Submits a prompt to the gemini-1.5-flash model, enforcing JSON output.
    Uses Tenacity to execute up to 3 retry attempts with exponential backoff on failure.
    """
    logger.info("Submitting prompt to Gemini API...")
    # Initialize the model inside the wrapper to guarantee thread-safe instantiation in worker processes
    model = genai.GenerativeModel('gemini-1.5-flash')
    
    response = model.generate_content(
        prompt,
        generation_config={"response_mime_type": "application/json"}
    )
    
    if not response.text:
        raise ValueError("Received empty response from Gemini API.")
        
    return response.text
