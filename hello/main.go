package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/joho/godotenv"
	maxbot "github.com/max-messenger/max-bot-api-client-go"
	"github.com/max-messenger/max-bot-api-client-go/schemes"
	_ "modernc.org/sqlite"
)

var db *sql.DB

const (
	StateIdle              = "idle"
	StateWaitingForAccount = "waiting_for_account"
	StateWaitingForReading = "waiting_for_reading"
)

var userStates sync.Map

func setState(chatID int64, state string) {
	userStates.Store(chatID, state)
	log.Printf("[FSM] Пользователь %d перешел в состояние: %s", chatID, state)
}

func getState(chatID int64) string {
	state, ok := userStates.Load(chatID)
	if !ok {
		return StateIdle
	}
	return state.(string)
}

func initDB() error {
	var err error
	db, err = sql.Open("sqlite", "./gas_bot.db")
	if err != nil {
		return err
	}

	createUsersTable := `
	CREATE TABLE IF NOT EXISTS users (
		chat_id INTEGER PRIMARY KEY,
		username TEXT,
		account_number TEXT UNIQUE,
		registered_at DATETIME DEFAULT CURRENT_TIMESTAMP
	);`

	createReadingsTable := `
	CREATE TABLE IF NOT EXISTS meter_readings (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		chat_id INTEGER NOT NULL,
		account_number TEXT NOT NULL,
		reading REAL NOT NULL,
		reading_date DATETIME DEFAULT CURRENT_TIMESTAMP,
		FOREIGN KEY (chat_id) REFERENCES users(chat_id)
	);`

	createIndex := `
	CREATE INDEX IF NOT EXISTS idx_account_number ON meter_readings(account_number);`

	if _, err := db.Exec(createUsersTable); err != nil {
		return fmt.Errorf("ошибка создания таблицы users: %v", err)
	}

	if _, err := db.Exec(createReadingsTable); err != nil {
		return fmt.Errorf("ошибка создания таблицы meter_readings: %v", err)
	}

	if _, err := db.Exec(createIndex); err != nil {
		return fmt.Errorf("ошибка создания индекса: %v", err)
	}

	log.Println("База данных инициализирована успешно")
	return nil
}

func validateAccountNumber(account string) bool {
	matched, _ := regexp.MatchString(`^\d{8,12}$`, account)
	return matched
}

func validateReading(reading string) (float64, bool) {
	value, err := strconv.ParseFloat(reading, 64)
	if err != nil || value < 0 || value > 999999.999 {
		return 0, false
	}
	return value, true
}

func saveUser(chatID int64, username, accountNumber string) error {
	query := `INSERT OR REPLACE INTO users (chat_id, username, account_number) VALUES (?, ?, ?)`
	_, err := db.Exec(query, chatID, username, accountNumber)
	if err != nil {
		log.Printf("Ошибка сохранения пользователя %d: %v", chatID, err)
	}
	return err
}

func getUser(chatID int64) (string, error) {
	var accountNumber string
	query := `SELECT account_number FROM users WHERE chat_id = ?`
	err := db.QueryRow(query, chatID).Scan(&accountNumber)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		log.Printf("Ошибка получения пользователя %d: %v", chatID, err)
	}
	return accountNumber, err
}

func getUserByAccount(accountNumber string) (int64, error) {
	var chatID int64
	query := `SELECT chat_id FROM users WHERE account_number = ?`
	err := db.QueryRow(query, accountNumber).Scan(&chatID)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		log.Printf("Ошибка поиска по лицевому счету %s: %v", accountNumber, err)
	}
	return chatID, err
}

func saveMeterReading(chatID int64, accountNumber string, reading float64) error {
	query := `INSERT INTO meter_readings (chat_id, account_number, reading) VALUES (?, ?, ?)`
	_, err := db.Exec(query, chatID, accountNumber, reading)
	if err != nil {
		log.Printf("Ошибка сохранения показания для %s: %v", accountNumber, err)
	} else {
		log.Printf("Показание %.3f сохранено для счета %s", reading, accountNumber)
	}
	return err
}

func getLastReading(accountNumber string) (float64, time.Time, error) {
	var reading float64
	var readingDate time.Time
	query := `SELECT reading, reading_date FROM meter_readings 
			  WHERE account_number = ? 
			  ORDER BY reading_date DESC LIMIT 1`
	err := db.QueryRow(query, accountNumber).Scan(&reading, &readingDate)
	if err == sql.ErrNoRows {
		return 0, time.Time{}, nil
	}
	if err != nil {
		log.Printf("Ошибка получения последнего показания для %s: %v", accountNumber, err)
	}
	return reading, readingDate, err
}

func createMainMenu() *maxbot.Keyboard {
	return maxbot.InlineKeyboard(
		maxbot.Row(maxbot.BtnMsg("Войти по лицевому счету")),
	)
}

func createUserMenu() *maxbot.Keyboard {
	return maxbot.InlineKeyboard(
		maxbot.Row(maxbot.BtnMsg("Передать показания")),
		maxbot.Row(maxbot.BtnMsg("Узнать задолженность")),
		maxbot.Row(maxbot.BtnMsg("История показаний")),
		maxbot.Row(maxbot.BtnMsg("Задать вопрос")),
	)
}

func sendMessageWithMenu(api *maxbot.Api, ctx context.Context, chatID int64, text string) error {
	msg := maxbot.NewMessage().
		SetChat(chatID).
		SetText(text).
		AddKeyboard(createMainMenu())

	return api.Messages.Send(ctx, msg)
}

func sendUserMenu(api *maxbot.Api, ctx context.Context, chatID int64, text string) error {
	msg := maxbot.NewMessage().
		SetChat(chatID).
		SetText(text).
		AddKeyboard(createUserMenu())

	return api.Messages.Send(ctx, msg)
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lshortfile)
	log.Println("Запуск бота...")

	_ = godotenv.Load()
	token := os.Getenv("TOKEN")
	if token == "" {
		log.Fatal("Переменная окружения TOKEN не установлена")
	}

	if err := initDB(); err != nil {
		log.Fatalf("Ошибка инициализации БД: %v", err)
	}
	defer db.Close()

	api, err := maxbot.New(token)
	if err != nil {
		log.Fatalf("Ошибка создания клиента: %v", err)
	}

	ctx := context.Background()
	botInfo, err := api.Bots.GetBot(ctx)
	if err != nil {
		log.Fatalf("Ошибка получения информации о боте: %v", err)
	}

	log.Printf("Бот запущен: @%s", botInfo.Username)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		log.Println("Получен сигнал завершения, останавливаем бота...")
		cancel()
	}()

	updatesChan := api.GetUpdates(ctx)

	for update := range updatesChan {
		switch upd := update.(type) {
		case *schemes.MessageCreatedUpdate:
			chatID := upd.Message.Recipient.ChatId
			text := strings.TrimSpace(upd.Message.Body.Text)

			log.Printf("Получено сообщение от %d: %s", chatID, text)

			if text == "/start" {
				handleStartCommand(api, ctx, chatID, botInfo.Name)
				continue
			}

			state := getState(chatID)
			username := upd.Message.Sender.Name

			switch state {
			case StateWaitingForAccount:
				handleAccountInput(api, ctx, chatID, text, username)
			case StateWaitingForReading:
				handleReadingInput(api, ctx, chatID, text)
			default:
				handleMenuCommand(api, ctx, chatID, text)
			}
		}
	}

	log.Println("Бот остановлен")
}

func handleStartCommand(api *maxbot.Api, ctx context.Context, chatID int64, botName string) {
	setState(chatID, StateWaitingForAccount)

	reply := fmt.Sprintf(
		"Здравствуйте! Это бот %s.\n\n"+
			"Пожалуйста, введите номер вашего лицевого счета для оплаты газа.\n\n"+
			"Номер лицевого счета должен содержать от 8 до 12 цифр.",
		botName,
	)

	msg := maxbot.NewMessage().SetChat(chatID).SetText(reply)
	if err := api.Messages.Send(ctx, msg); err != nil {
		log.Printf("Ошибка отправки: %v", err)
	}
}

func handleAccountInput(api *maxbot.Api, ctx context.Context, chatID int64, text string, username string) {
	if !validateAccountNumber(text) {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Некорректный номер лицевого счета.\n\n" +
				"Номер должен содержать от 8 до 12 цифр.\n" +
				"Попробуйте еще раз:")
		api.Messages.Send(ctx, msg)
		return
	}

	existingChatID, err := getUserByAccount(text)
	if err != nil {
		log.Printf("Ошибка проверки лицевого счета: %v", err)
		return
	}

	if existingChatID != 0 && existingChatID != chatID {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Этот лицевой счет уже используется другим пользователем.\n\n" +
				"Пожалуйста, введите другой номер:")
		api.Messages.Send(ctx, msg)
		return
	}

	if err := saveUser(chatID, username, text); err != nil {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Произошла ошибка при сохранении. Попробуйте позже.")
		api.Messages.Send(ctx, msg)
		return
	}

	setState(chatID, StateIdle)

	reply := fmt.Sprintf(
		"Лицевой счет %s успешно сохранен!\n\n"+
			"Теперь вы можете пользоваться меню:",
		text,
	)

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleReadingInput(api *maxbot.Api, ctx context.Context, chatID int64, text string) {
	accountNumber, err := getUser(chatID)
	if err != nil || accountNumber == "" {
		setState(chatID, StateIdle)
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Ошибка: пользователь не найден. Начните заново с /start")
		api.Messages.Send(ctx, msg)
		return
	}

	reading, valid := validateReading(text)
	if !valid {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Некорректные показания.\n\n" +
				"Показания должны быть:\n" +
				"- Числом (целым или дробным)\n" +
				"- Не меньше 0\n" +
				"- Не больше 999999.999\n\n" +
				"Пример: 665.547\n\n" +
				"Попробуйте еще раз:")
		api.Messages.Send(ctx, msg)
		return
	}

	lastReading, lastDate, _ := getLastReading(accountNumber)
	if lastReading > 0 && reading < lastReading {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText(fmt.Sprintf(
				"Новые показания (%.3f) меньше предыдущих (%.3f от %s).\n\n"+
					"Пожалуйста, проверьте и введите корректные показания:",
				reading, lastReading, lastDate.Format("02.01.2006"),
			))
		api.Messages.Send(ctx, msg)
		return
	}

	if err := saveMeterReading(chatID, accountNumber, reading); err != nil {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Ошибка при сохранении показаний. Попробуйте позже.")
		api.Messages.Send(ctx, msg)
		return
	}

	setState(chatID, StateIdle)

	reply := fmt.Sprintf(
		"Показания успешно переданы!\n\n"+
			"Лицевой счет: %s\n"+
			"Показания: %.3f\n"+
			"Дата: %s\n\n"+
			"Выберите действие:",
		accountNumber, reading, time.Now().Format("02.01.2006 15:04"),
	)

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleMenuCommand(api *maxbot.Api, ctx context.Context, chatID int64, command string) {
	accountNumber, err := getUser(chatID)
	if err != nil {
		log.Printf("Ошибка получения пользователя %d: %v", chatID, err)
		return
	}

	if accountNumber == "" {
		setState(chatID, StateWaitingForAccount)
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Сначала введите номер лицевого счета:")
		api.Messages.Send(ctx, msg)
		return
	}

	switch command {
	case "Передать показания":
		handleTransferReading(api, ctx, chatID, accountNumber)
	case "Узнать задолженность":
		handleGetDebt(api, ctx, chatID, accountNumber)
	case "История показаний":
		handleReadingHistory(api, ctx, chatID, accountNumber)
	case "Задать вопрос":
		handleAskQuestion(api, ctx, chatID)
	default:
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Выберите пункт из меню:")
		api.Messages.Send(ctx, msg)
	}
}

func handleTransferReading(api *maxbot.Api, ctx context.Context, chatID int64, accountNumber string) {
	lastReading, lastDate, _ := getLastReading(accountNumber)

	var lastInfo string
	if lastReading > 0 {
		lastInfo = fmt.Sprintf(
			"\nПоследнее показание: %.3f (от %s)",
			lastReading, lastDate.Format("02.01.2006"),
		)
	} else {
		lastInfo = "\nЭто ваши первые показания"
	}

	setState(chatID, StateWaitingForReading)

	reply := fmt.Sprintf(
		"Передача показаний\n\n"+
			"Лицевой счет: %s%s\n\n"+
			"Введите текущие показания счетчика:\n"+
			"",
		accountNumber, lastInfo,
	)

	msg := maxbot.NewMessage().SetChat(chatID).SetText(reply)
	if err := api.Messages.Send(ctx, msg); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleGetDebt(api *maxbot.Api, ctx context.Context, chatID int64, accountNumber string) {
	reply := fmt.Sprintf(
		"Проверка задолженности\n\n"+
			"Лицевой счет: %s\n\n"+
			"Загрузка информации...\n\n"+
			"(Функция в разработке)",
		accountNumber,
	)

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleReadingHistory(api *maxbot.Api, ctx context.Context, chatID int64, accountNumber string) {
	query := `SELECT reading, reading_date FROM meter_readings 
			  WHERE account_number = ? 
			  ORDER BY reading_date DESC LIMIT 5`
	rows, err := db.Query(query, accountNumber)
	if err != nil {
		log.Printf("Ошибка получения истории: %v", err)
		return
	}
	defer rows.Close()

	var history strings.Builder
	history.WriteString(fmt.Sprintf("История показаний\n\nЛицевой счет: %s\n\n", accountNumber))

	count := 0
	for rows.Next() {
		var reading float64
		var readingDate time.Time
		if err := rows.Scan(&reading, &readingDate); err != nil {
			continue
		}
		count++
		history.WriteString(fmt.Sprintf(
			"%d. %.3f - %s\n",
			count, reading, readingDate.Format("02.01.2006 15:04"),
		))
	}

	if count == 0 {
		history.WriteString("История показаний пуста")
	}

	if err := sendUserMenu(api, ctx, chatID, history.String()); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleAskQuestion(api *maxbot.Api, ctx context.Context, chatID int64) {
	reply := "Задать вопрос\n\n" +
		"Напишите ваш вопрос, и оператор свяжется с вами в ближайшее время.\n\n" +
		"Или позвоните нам: 8-800-100-00-00"

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}
