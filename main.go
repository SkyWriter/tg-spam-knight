package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	tele "gopkg.in/telebot.v3"
	"gopkg.in/telebot.v3/middleware"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

type LogRecord struct {
	Timestamp string                 `json:"timestamp"`
	Type      string                 `json:"type"`
	Payload   map[string]interface{} `json:"payload"`
}

// logChan is a buffered channel to avoid blocking.
var logChan = make(chan *LogRecord, 1000)

// processLogs runs in a dedicated goroutine and handles all file writes
func processLogs() {
	// Open (or create) our events JSONL file once
	eventsFile, err := os.OpenFile("events.jsonl", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatalf("Could not open events log file: %v", err)
	}
	defer eventsFile.Close()

	// Continuously read log messages from the channel
	for record := range logChan {
		data, err := json.Marshal(record)
		if err != nil {
			log.Printf("Failed to serialize event record: %v", err)
			continue
		}
		// Write it as one JSON line
		eventsFile.Write(data)
		eventsFile.Write([]byte("\n"))
		eventsFile.Sync()
	}
}

func logEvent(eventType string, payload map[string]interface{}) {
	record := &LogRecord{
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Type:      eventType,
		Payload:   payload,
	}

	// Send to the logging goroutine.
	logChan <- record
}

// eventLoggingMiddleware logs every update handled by the bot.
func eventLoggingMiddleware(next tele.HandlerFunc) tele.HandlerFunc {
	return func(c tele.Context) error {
		logEvent("telegram", map[string]interface{}{
			"timestamp": time.Now().UTC().Format(time.RFC3339),
			"type":      "telegram",
			"payload":   c.Update(),
		})
		return next(c)
	}
}

// UserState tracks a user’s challenge state.
type UserState struct {
	MessageCount int
	ChallengeMsg *tele.Message
	CorrectEmoji string
	Passed       bool
}

// UserFailures tracks failure counts.
type UserFailures struct {
	FailCount int
}

// Global maps with mutexes for thread-safe access.
var (
	userStates      = make(map[int64]*UserState)
	userStatesMutex sync.RWMutex

	messageCounts      = make(map[int64]int)
	messageCountsMutex sync.RWMutex

	userFailures      = make(map[int64]*UserFailures)
	userFailuresMutex sync.RWMutex
)

// Bot configuration.
// Default values are provided here; they can be overridden via command-line flags or environment variables.
var (
	botToken         string
	channelID        int64
	countsFilePath   = "message-counts.json"
	failuresFilePath = "failures-count.json"
	startupTime      = time.Now().Unix()
	stateFilePath    = fmt.Sprintf("spam-bot-state-%d.json", startupTime)
	stateFilePattern = "spam-bot-state-*.json"
)

// Pre-compiled replacers for Markdown escaping and stripping.
var markdownEscaper = strings.NewReplacer(
	"_", "\\_",
	"*", "\\*",
	"[", "\\[",
	"]", "\\]",
	"(", "\\(",
	")", "\\)",
	"~", "\\~",
	"`", "\\`",
	">", "\\>",
	"#", "\\#",
	"+", "\\+",
	"-", "\\-",
	"=", "\\=",
	"|", "\\|",
	".", "\\.",
	"!", "\\!",
)

var markdownStripper = strings.NewReplacer(
	"_", "",
	"*", "",
	"[", "",
	"]", "",
	"(", "",
	")", "",
	"~", "",
	"`", "",
	">", "",
	"#", "",
	"+", "",
	"-", "",
	"=", "",
	"|", "",
	".", "",
	"!", "",
)

func escapeMarkdown(text string) string {
	return markdownEscaper.Replace(text)
}

func stripMarkdown(text string) string {
	return markdownStripper.Replace(text)
}

// periodicallyOutputStats logs current counts every minute.
func periodicallyOutputStats() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()

	for range ticker.C {
		userStatesMutex.RLock()
		usCount := len(userStates)
		userStatesMutex.RUnlock()

		messageCountsMutex.RLock()
		mcCount := len(messageCounts)
		messageCountsMutex.RUnlock()

		userFailuresMutex.RLock()
		ufCount := len(userFailures)
		userFailuresMutex.RUnlock()

		stats := map[string]interface{}{
			"userStatesCount":    usCount,
			"messageCountsCount": mcCount,
			"userFailuresCount":  ufCount,
		}

		statsJSON, err := json.Marshal(stats)
		if err != nil {
			log.Printf("Error marshaling stats to JSON: %v", err)
			continue
		}

		log.Printf("Current stats: %s", statsJSON)
	}
}

func main() {
	// Set up command-line flags and environment variable overrides.
	pflag.String("bot_token", botToken, "Telegram Bot Token")
	pflag.Int64("channel_id", channelID, "Channel ID where the bot is active")
	pflag.Parse()

	viper.BindPFlag("bot_token", pflag.Lookup("bot_token"))
	viper.BindPFlag("channel_id", pflag.Lookup("channel_id"))

	// Allow environment variables with the prefix SPAM_BOT (e.g. SPAM_BOT_BOT_TOKEN)
	viper.SetEnvPrefix("SPAM_BOT")
	viper.AutomaticEnv()

	// Override the defaults if provided.
	// Read configuration.
	botToken = viper.GetString("bot_token")
	if botToken == "" {
		log.Fatal("bot_token must be provided via flag or environment variable")
	}

	channelID = viper.GetInt64("channel_id")
	if channelID == 0 {
		log.Fatal("channel_id must be provided via flag or environment variable")
	}

	// Start the log processing goroutine.
	go processLogs()

	// Load persistent states.
	if err := loadUserStates(); err != nil {
		log.Printf("Error loading user states: %v", err)
	}
	if err := loadMessageCounts(); err != nil {
		log.Printf("Error loading message counts: %v", err)
	}
	if err := loadUserFailures(); err != nil {
		log.Printf("Error loading user failures: %v", err)
	}
	go periodicallyOutputStats()

	// Set up graceful shutdown.
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signalChan
		log.Println("Received termination signal, shutting down...")
		// Close log channel to flush any remaining logs.
		close(logChan)
		// Save states.
		if err := saveUserStates(); err != nil {
			log.Printf("Error saving user states: %v", err)
		}
		if err := saveMessageCounts(); err != nil {
			log.Printf("Error saving message counts: %v", err)
		}
		if err := saveUserFailures(); err != nil {
			log.Printf("Error saving user failures: %v", err)
		}
		os.Exit(0)
	}()

	// Initialize the bot.
	pref := tele.Settings{
		Token:  botToken,
		Poller: &tele.LongPoller{Timeout: 10 * time.Second},
	}

	b, err := tele.NewBot(pref)
	if err != nil {
		log.Fatal(err)
	}

	// Use built-in logger middleware.
	b.Use(middleware.Logger())
	// JSON Lines logger.
	b.Use(eventLoggingMiddleware)

	// Handle new users joining the group or channel.
	b.Handle(tele.OnUserJoined, func(c tele.Context) error {
		userID := c.Sender().ID

		userStatesMutex.Lock()
		userStates[userID] = &UserState{
			MessageCount: 0,
			Passed:       false,
		}
		userStatesMutex.Unlock()

		messageCountsMutex.Lock()
		if _, exists := messageCounts[userID]; !exists {
			messageCounts[userID] = 0
		}
		messageCountsMutex.Unlock()

		userFailuresMutex.Lock()
		userFailures[userID] = &UserFailures{
			FailCount: 0,
		}
		userFailuresMutex.Unlock()

		log.Printf("User %d marked as not passed (joined event).", userID)
		logEvent("join", map[string]interface{}{"userId": userID})
		return nil
	})

	// Function to handle both text and photo messages.
	handleMessage := func(c tele.Context) error {
		userID := c.Sender().ID

		// Check if the user is an admin.
		if isAdmin(c) {
			log.Printf("User %d is an admin. Skipping message processing.", userID)
			logEvent("adminSkip", map[string]interface{}{"userId": userID})
			return nil
		}

		if userID == 777000 {
			log.Printf("User %d is a Telegram internal user. Skipping message processing.", userID)
			return nil
		}

		// Skip specific user IDs (could be externalized to config).
		if userID == 1105533171 || userID == 159758001 {
			log.Printf("User %d is marked to be skipped due to TG bugs. Skipping message processing.", userID)
			return nil
		}

		// Update message count.
		messageCountsMutex.Lock()
		messageCounts[userID]++
		messageCountsMutex.Unlock()

		// Ensure user state exists.
		userStatesMutex.Lock()
		state, exists := userStates[userID]
		if !exists {
			state = &UserState{MessageCount: 0, Passed: false}
			userStates[userID] = state
		}
		userStatesMutex.Unlock()

		// If the user hasn't passed the challenge yet.
		if !state.Passed {
			log.Printf("User %d has not passed, presenting the challenge", userID)

			// Update message count in state.
			userStatesMutex.Lock()
			state.MessageCount++
			localMsgCount := state.MessageCount
			userStatesMutex.Unlock()

			if localMsgCount == 1 {
				// First message, delete and issue the challenge.
				if err := c.Delete(); err != nil {
					log.Printf("Error deleting message: %v", err)
				}
				logEvent("messageDeleted", map[string]interface{}{
					"userId":       userID,
					"messageCount": localMsgCount,
				})

				// Create a random emoji challenge.
				emojis := []rune{'🍎', '🚗', '🐶', '🌞', '⚽', '🎃', '🎸', '📚'}
				correctEmoji := emojis[rand.Intn(len(emojis))]

				// Prepare inline keyboard.
				keyboard := &tele.ReplyMarkup{}
				buttons := make([]tele.Btn, len(emojis))
				for i, emoji := range emojis {
					buttons[i] = keyboard.Data(string(emoji), string(emoji))
				}
				keyboard.Inline(keyboard.Row(buttons...))

				// Build the mention.
				user := c.Sender()
				firstName := user.FirstName
				lastName := user.LastName
				fullName := firstName
				if lastName != "" {
					fullName += " " + lastName
				}
				var mention string
				if user.Username != "" {
					mention = fmt.Sprintf("@%s", escapeMarkdown(user.Username))
				} else if fullName != "" {
					mention = fmt.Sprintf("[%s](tg://user?id=%d)", stripMarkdown(fullName), user.ID)
				} else {
					mention = fmt.Sprintf("[User](tg://user?id=%d)", user.ID)
				}

				challengeMsg := fmt.Sprintf("%s, пожалуйста, выберите смайлик %c, чтобы доказать, что Вы не бот. После этого Вы сможете заново отправить своё сообщение.", mention, correctEmoji)
				botMsg, err := c.Bot().Send(c.Chat(), challengeMsg, keyboard, tele.ModeMarkdown, tele.Silent)
				if err != nil {
					return err
				}
				logEvent("challengeShow", map[string]interface{}{
					"userId":    user.ID,
					"messageId": botMsg.ID,
					"text":      challengeMsg,
				})

				// Save challenge details.
				userStatesMutex.Lock()
				state.CorrectEmoji = string(correctEmoji)
				state.ChallengeMsg = botMsg
				userStatesMutex.Unlock()

				// Use time.AfterFunc for challenge timeout.
				bot := c.Bot()
				time.AfterFunc(2*time.Minute, func() {
					userStatesMutex.Lock()
					defer userStatesMutex.Unlock()
					if state != nil && !state.Passed {
						// Time's up, handle failure.
						handleCaptchaFailure(c, userID)
						bot.Delete(botMsg)
						state.MessageCount = 0
						state.ChallengeMsg = nil
						logEvent("challengeTimeout", map[string]interface{}{"userId": userID})
					}
				})
			} else {
				// Subsequent messages before passing are simply deleted.
				if err := c.Delete(); err != nil {
					log.Printf("Error deleting message: %v", err)
				}
				logEvent("messageDeleted", map[string]interface{}{
					"userId":       userID,
					"messageCount": localMsgCount,
				})
			}
		}

		return nil
	}

	for _, ep := range []string{
		tele.OnText, tele.OnPhoto, tele.OnDocument, tele.OnSticker,
		tele.OnVideo, tele.OnAnimation, tele.OnAudio, tele.OnVoice,
		tele.OnVideoNote, tele.OnContact, tele.OnLocation, tele.OnVenue,
		tele.OnDice, tele.OnPoll, tele.OnGame,
	} {
		b.Handle(ep, handleMessage)
	}

	// Handle callback queries (emoji clicks).
	b.Handle(tele.OnCallback, func(c tele.Context) error {
		userID := c.Sender().ID
		userStatesMutex.RLock()
		state, exists := userStates[userID]
		userStatesMutex.RUnlock()

		if exists && state.ChallengeMsg != nil && !state.Passed {
			cleanedData := strings.TrimPrefix(c.Data(), "\u000c")
			if cleanedData == state.CorrectEmoji {
				// Correct emoji selected.
				userStatesMutex.Lock()
				state.Passed = true
				challengeMsg := state.ChallengeMsg
				state.ChallengeMsg = nil
				userStatesMutex.Unlock()

				c.Bot().Delete(challengeMsg)
				logEvent("challengeSuccess", map[string]interface{}{
					"userId": userID,
					"emoji":  cleanedData,
				})
				return c.Respond(&tele.CallbackResponse{Text: "Ура! Вы успешно прошли проверку!"})
			} else {
				// Wrong emoji clicked.
				handleCaptchaFailure(c, userID)
				c.Bot().Delete(state.ChallengeMsg)
				userStatesMutex.Lock()
				state.MessageCount = 0
				state.ChallengeMsg = nil
				userStatesMutex.Unlock()

				logEvent("challengeFailure", map[string]interface{}{
					"userId":      userID,
					"chosenEmoji": cleanedData,
				})
				return c.Respond(&tele.CallbackResponse{Text: "Неверное emoji. Попробуйте ещё раз.", ShowAlert: true})
			}
		}

		return nil
	})

	// Start periodic saving of states.
	go periodicallySaveUserStates()
	go periodicallySaveMessageCounts()
	go periodicallySaveUserFailures()

	log.Println("Bot is running...")
	b.Start()
}

// handleCaptchaFailure increments the failure count and bans the user if necessary.
func handleCaptchaFailure(c tele.Context, userID int64) {
	userFailuresMutex.Lock()
	defer userFailuresMutex.Unlock()
	failures, exists := userFailures[userID]
	if !exists {
		failures = &UserFailures{FailCount: 0}
		userFailures[userID] = failures
	}
	failures.FailCount++
	if failures.FailCount >= 3 {
		if err := c.Bot().Ban(c.Chat(), &tele.ChatMember{User: &tele.User{ID: userID}}); err != nil {
			log.Printf("Error banning user %d: %v", userID, err)
		} else {
			log.Printf("User %d banned after %d failed attempts.", userID, failures.FailCount)
			logEvent("ban", map[string]interface{}{"userId": userID})
		}
	}
}

// isAdmin checks if a user is an admin in the current chat.
func isAdmin(c tele.Context) bool {
	admins, err := c.Bot().AdminsOf(c.Chat())
	if err != nil {
		log.Printf("Error fetching admins: %v", err)
		return false
	}

	for _, admin := range admins {
		if admin.User.ID == c.Sender().ID {
			return true
		}
	}
	return false
}

// loadUserStates loads and merges state files.
func loadUserStates() error {
	files, err := filepath.Glob(stateFilePattern)
	if err != nil {
		return err
	}

	sort.Slice(files, func(i, j int) bool {
		return extractTimestamp(files[i]) < extractTimestamp(files[j])
	})

	for _, file := range files {
		log.Printf("Loading user state from %s", file)
		if err := mergeUserStateFromFile(file); err != nil {
			log.Printf("Error loading state from %s: %v", file, err)
		}
	}

	log.Println("Final merged user states loaded.")
	return nil
}

func extractTimestamp(filename string) int64 {
	parts := strings.Split(filename, "-")
	if len(parts) < 5 {
		return 0
	}
	timestampStr := strings.TrimSuffix(parts[4], ".json")
	timestamp, err := strconv.ParseInt(timestampStr, 10, 64)
	if err != nil {
		return 0
	}
	return timestamp
}

func mergeUserStateFromFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	var tempState map[int64]*UserState
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&tempState); err != nil {
		return err
	}

	userStatesMutex.Lock()
	defer userStatesMutex.Unlock()
	for userID, state := range tempState {
		if existing, exists := userStates[userID]; exists {
			if state.Passed {
				existing.Passed = true
			}
			existing.MessageCount = state.MessageCount
		} else {
			userStates[userID] = state
		}
	}
	return nil
}

// saveUserStates writes the userStates map to file.
func saveUserStates() error {
	userStatesMutex.RLock()
	defer userStatesMutex.RUnlock()

	file, err := os.Create(stateFilePath)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	if err := encoder.Encode(userStates); err != nil {
		return err
	}

	log.Printf("User states saved to %s", stateFilePath)
	return nil
}

// loadMessageCounts loads the messageCounts from file.
func loadMessageCounts() error {
	file, err := os.Open(countsFilePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()

	messageCountsMutex.Lock()
	defer messageCountsMutex.Unlock()
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&messageCounts); err != nil {
		return err
	}

	log.Println("Message counts loaded from file.")
	return nil
}

// saveMessageCounts writes the messageCounts map to file.
func saveMessageCounts() error {
	messageCountsMutex.RLock()
	defer messageCountsMutex.RUnlock()

	file, err := os.Create(countsFilePath)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	if err := encoder.Encode(messageCounts); err != nil {
		return err
	}

	log.Println("Message counts saved to file.")
	return nil
}

// loadUserFailures loads the userFailures from file.
func loadUserFailures() error {
	file, err := os.Open(failuresFilePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()

	userFailuresMutex.Lock()
	defer userFailuresMutex.Unlock()
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&userFailures); err != nil {
		return err
	}

	log.Println("User failures loaded from file.")
	return nil
}

// saveUserFailures writes the userFailures map to file.
func saveUserFailures() error {
	userFailuresMutex.RLock()
	defer userFailuresMutex.RUnlock()

	file, err := os.Create(failuresFilePath)
	if err != nil {
		return err
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	if err := encoder.Encode(userFailures); err != nil {
		return err
	}

	log.Println("User failures saved to file.")
	return nil
}

// periodicallySaveUserStates saves the user states every 10 seconds.
func periodicallySaveUserStates() {
	for {
		time.Sleep(10 * time.Second)
		if err := saveUserStates(); err != nil {
			log.Printf("Error saving user states: %v", err)
		}
	}
}

// periodicallySaveMessageCounts saves the message counts every 10 seconds.
func periodicallySaveMessageCounts() {
	for {
		time.Sleep(10 * time.Second)
		if err := saveMessageCounts(); err != nil {
			log.Printf("Error saving message counts: %v", err)
		}
	}
}

// periodicallySaveUserFailures saves the user failures every 10 seconds.
func periodicallySaveUserFailures() {
	for {
		time.Sleep(10 * time.Second)
		if err := saveUserFailures(); err != nil {
			log.Printf("Error saving user failures: %v", err)
		}
	}
}
