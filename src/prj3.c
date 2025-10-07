#include "logger/logger.h"
#include "utils/utils.h"
#include "config/config.h"

int main(int argc, char const* argv[]) {
  info("Process started\n");

  initializeEnvVariables();
  debug("Successfully initialized context.\n");
  debug("============================================\n\n\n\n");

  debug("============================================\n");
  debug("Parsing CLI arguments.\n");
  parseArgs(argc, (char* const*)argv);
  debug("Successfully parsed CLI arguments.\n");
  debug("============================================\n\n\n\n");

  return 0;
}
