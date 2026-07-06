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
	"github.com/shopspring/decimal"
)

var db *sql.DB

// Состояния пользователя (FSM)
const (
	StateIdle              = "idle"
	StateWaitingForAccount = "waiting_for_account"
	StateWaitingForReading = "waiting_for_reading"
)

// Хранилище состояний пользователей
var userStates sync.Map

// Модели данных, соответствующие таблицам БД

type User struct {
	ID         int
	UserID     string
	FirstName  string
	LastName   string
	Username   string
	Account    int
	DateCreate time.Time
}

type UserAccount struct {
	ID        int
	BotUserID int
	Account   int
	AddDate   time.Time
}

type UserAction struct {
	ID          int
	UserID      string
	FirstName   string
	LastName    string
	Username    string
	Account     int
	DateCreate  time.Time
	Type        int
	Description string
}

type UserMessage struct {
	ID         int
	UserID     string
	FirstName  string
	LastName   string
	Username   string
	Account    int
	Step       string
	DateCreate time.Time
	Message    string
}

type Abonent struct {
	Account int
	FIO     string
	Saldo   string
}

type AbonentWithMeter struct {
	Account   int
	Title     string
	Code      string
	Prefix    int
	LastValue decimal.Decimal
	CheckDate time.Time
}

type SentMeterValue struct {
	Account   int
	Code      string
	Prefix    int
	LastValue decimal.Decimal
	SentDate  string
}

// Установка состояния пользователя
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

// Инициализация подключения к БД
func initDB() error {
	var err error

	// Подключение к PostgreSQL
	// Формат: host=... port=... user=... password=... dbname=... sslmode=...
	connStr := os.Getenv("DATABASE_URL")
	if connStr == "" {
		// Альтернативный вариант через отдельные переменные
		host := os.Getenv("DB_HOST")
		port := os.Getenv("DB_PORT")
		user := os.Getenv("DB_USER")
		password := os.Getenv("DB_PASSWORD")
		dbname := os.Getenv("DB_NAME")
		sslmode := os.Getenv("DB_SSLMODE")

		if sslmode == "" {
			sslmode = "disable"
		}

		connStr = fmt.Sprintf(
			"host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
			host, port, user, password, dbname, sslmode,
		)
	}

	db, err = sql.Open("postgres", connStr)
	if err != nil {
		return fmt.Errorf("ошибка подключения к БД: %v", err)
	}

	// Проверка подключения
	if err = db.Ping(); err != nil {
		return fmt.Errorf("не удалось подключиться к БД: %v", err)
	}

	// Настройка пула соединений
	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	log.Println("База данных подключена успешно")
	return nil
}

// Валидация лицевого счета (8-12 цифр)
func validateAccountNumber(account string) bool {
	matched, _ := regexp.MatchString(`^\d{8,12}$`, account)
	return matched
}

// Валидация показаний (число с плавающей точкой)
func validateReading(reading string) (decimal.Decimal, bool) {
	value, err := decimal.NewFromString(reading)
	if err != nil || value.IsNegative() || value.GreaterThan(decimal.NewFromInt(999999)) {
		return decimal.Zero, false
	}
	return value, true
}

// Сохранение пользователя в hl_bot_users
func saveUser(userID string, firstName, lastName, username string, account int) error {
	query := `
		INSERT INTO hl_bot_users (UF_USER_ID, UF_FIRST_NAME, UF_LAST_NAME, UF_USERNAME, UF_ACCOUNT, UF_DATE_CREATE)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (UF_USER_ID) 
		DO UPDATE SET 
			UF_FIRST_NAME = $2,
			UF_LAST_NAME = $3,
			UF_USERNAME = $4,
			UF_ACCOUNT = $5
	`
	_, err := db.Exec(query, userID, firstName, lastName, username, account, time.Now())
	if err != nil {
		log.Printf("Ошибка сохранения пользователя %s: %v", userID, err)
	}
	return err
}

// Сохранение привязки пользователя к лицевому счету в hl_bot_accounts
func saveUserAccount(botUserID int, account int) error {
	query := `
		INSERT INTO hl_bot_accounts (UF_BOT_USER_ID, UF_ACCOUNT, UF_ADD_DATE)
		VALUES ($1, $2, $3)
		ON CONFLICT (UF_BOT_USER_ID, UF_ACCOUNT) DO NOTHING
	`
	_, err := db.Exec(query, botUserID, account, time.Now())
	if err != nil {
		log.Printf("Ошибка сохранения привязки счета: %v", err)
	}
	return err
}

// Получение пользователя по userID
func getUserByUserID(userID string) (*User, error) {
	query := `
		SELECT ID, UF_USER_ID, UF_FIRST_NAME, UF_LAST_NAME, UF_USERNAME, UF_ACCOUNT, UF_DATE_CREATE
		FROM hl_bot_users
		WHERE UF_USER_ID = $1
	`
	user := &User{}
	err := db.QueryRow(query, userID).Scan(
		&user.ID, &user.UserID, &user.FirstName, &user.LastName,
		&user.Username, &user.Account, &user.DateCreate,
	)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		log.Printf("Ошибка получения пользователя %s: %v", userID, err)
		return nil, err
	}
	return user, nil
}

// Получение лицевых счетов пользователя
func getUserAccounts(botUserID int) ([]int, error) {
	query := `
		SELECT UF_ACCOUNT
		FROM hl_bot_accounts
		WHERE UF_BOT_USER_ID = $1
		ORDER BY UF_ADD_DATE DESC
	`
	rows, err := db.Query(query, botUserID)
	if err != nil {
		log.Printf("Ошибка получения счетов пользователя %d: %v", botUserID, err)
		return nil, err
	}
	defer rows.Close()

	var accounts []int
	for rows.Next() {
		var account int
		if err := rows.Scan(&account); err != nil {
			continue
		}
		accounts = append(accounts, account)
	}
	return accounts, nil
}

// Сохранение действия пользователя в hl_bot_users_actions
func saveUserAction(userID, firstName, lastName, username string, account int, actionType int, description string) error {
	query := `
		INSERT INTO hl_bot_users_actions (UF_USER_ID, UF_FIRST_NAME, UF_LAST_NAME, UF_USERNAME, UF_ACCOUNT, UF_DATE_CREATE, UF_TYPE, UF_DESCRIPTION)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`
	_, err := db.Exec(query, userID, firstName, lastName, username, account, time.Now(), actionType, description)
	if err != nil {
		log.Printf("Ошибка сохранения действия: %v", err)
	}
	return err
}

// Сохранение сообщения пользователя в hl_bot_users_messages
func saveUserMessage(userID, firstName, lastName, username string, account int, step, message string) error {
	query := `
		INSERT INTO hl_bot_users_messages (UF_USER_ID, UF_FIRST_NAME, UF_LAST_NAME, UF_USERNAME, UF_ACCOUNT, UF_STEP, UF_DATE_CREATE, UF_MESSAGE)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
	`
	_, err := db.Exec(query, userID, firstName, lastName, username, account, step, time.Now(), message)
	if err != nil {
		log.Printf("Ошибка сохранения сообщения: %v", err)
	}
	return err
}

// Получение абонента по лицевому счету из таблицы Абоненты
func getAbonent(account int) (*Abonent, error) {
	query := `
		SELECT "ЛицевойСчет", "ФИО", "Сальдо"
		FROM "Абоненты"
		WHERE "ЛицевойСчет" = $1
	`
	abonent := &Abonent{}
	err := db.QueryRow(query, account).Scan(&abonent.Account, &abonent.FIO, &abonent.Saldo)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		log.Printf("Ошибка получения абонента %d: %v", account, err)
		return nil, err
	}
	return abonent, nil
}

// Получение счетчиков абонента из таблицы АбонентыСоСчетчиком
func getAbonentMeters(account int) ([]AbonentWithMeter, error) {
	query := `
		SELECT "ЛицевойСчет", "Наименование", "Код", "ПрефиксПодразделения", "ЗначенияПоследнихПоказаний", "ДатаОчереднойПоверки"
		FROM "АбонентыСоСчетчиком"
		WHERE "ЛицевойСчет" = $1
	`
	rows, err := db.Query(query, account)
	if err != nil {
		log.Printf("Ошибка получения счетчиков для %d: %v", account, err)
		return nil, err
	}
	defer rows.Close()

	var meters []AbonentWithMeter
	for rows.Next() {
		var meter AbonentWithMeter
		if err := rows.Scan(&meter.Account, &meter.Title, &meter.Code, &meter.Prefix, &meter.LastValue, &meter.CheckDate); err != nil {
			continue
		}
		meters = append(meters, meter)
	}
	return meters, nil
}

// Сохранение переданных показаний в ПереданныеПоказанияСчетчика
func saveSentMeterValue(account int, code string, prefix int, lastValue decimal.Decimal) error {
	query := `
		INSERT INTO "ПереданныеПоказанияСчетчика" ("ЛицевойСчет", "КодПрибораУчета", "ПрефиксПодразделения", "ПоследнееПоказание", "ДатаПередачиПоказания")
		VALUES ($1, $2, $3, $4, $5)
	`
	sentDate := time.Now().Format("2006-01-02 15:04:05")
	_, err := db.Exec(query, account, code, prefix, lastValue, sentDate)
	if err != nil {
		log.Printf("Ошибка сохранения показаний: %v", err)
	}
	return err
}

// Получение последнего переданного показания
func getLastSentReading(account int, code string, prefix int) (decimal.Decimal, string, error) {
	query := `
		SELECT "ПоследнееПоказание", "ДатаПередачиПоказания"
		FROM "ПереданныеПоказанияСчетчика"
		WHERE "ЛицевойСчет" = $1 AND "КодПрибораУчета" = $2 AND "ПрефиксПодразделения" = $3
		ORDER BY "ДатаПередачиПоказания" DESC
		LIMIT 1
	`
	var lastValue decimal.Decimal
	var sentDate string
	err := db.QueryRow(query, account, code, prefix).Scan(&lastValue, &sentDate)
	if err == sql.ErrNoRows {
		return decimal.Zero, "", nil
	}
	if err != nil {
		log.Printf("Ошибка получения последнего показания: %v", err)
		return decimal.Zero, "", err
	}
	return lastValue, sentDate, nil
}

// Создание меню для неавторизованного пользователя
func createMainMenu() *maxbot.Keyboard {
	return maxbot.InlineKeyboard(
		maxbot.Row(maxbot.BtnMsg("Войти по лицевому счету")),
	)
}

// Создание меню для авторизованного пользователя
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

	account, err := strconv.Atoi(text)
	if err != nil {
		log.Printf("Ошибка преобразования номера счета: %v", err)
		return
	}

	// Проверяем, существует ли абонент с таким счетом
	abonent, err := getAbonent(account)
	if err != nil {
		log.Printf("Ошибка проверки абонента: %v", err)
		return
	}

	if abonent == nil {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Абонент с таким лицевым счетом не найден.\n\n" +
				"Пожалуйста, проверьте номер и попробуйте еще раз:")
		api.Messages.Send(ctx, msg)
		return
	}

	// Сохраняем пользователя
	userID := fmt.Sprintf("%d", chatID)
	if err := saveUser(userID, abonent.FIO, "", username, account); err != nil {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Произошла ошибка при сохранении. Попробуйте позже.")
		api.Messages.Send(ctx, msg)
		return
	}

	// Получаем ID пользователя для привязки счета
	user, _ := getUserByUserID(userID)
	if user != nil {
		saveUserAccount(user.ID, account)
	}

	// Сохраняем действие
	saveUserAction(userID, abonent.FIO, "", username, account, 1, "Вход по лицевому счету")

	setState(chatID, StateIdle)

	reply := fmt.Sprintf(
		"Лицевой счет %d успешно сохранен!\n\n"+
			"Абонент: %s\n\n"+
			"Теперь вы можете пользоваться меню:",
		account, abonent.FIO,
	)

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleReadingInput(api *maxbot.Api, ctx context.Context, chatID int64, text string) {
	userID := fmt.Sprintf("%d", chatID)
	user, err := getUserByUserID(userID)
	if err != nil || user == nil {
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
				"- Не больше 999999\n\n" +
				"Пример: 665.547\n\n" +
				"Попробуйте еще раз:")
		api.Messages.Send(ctx, msg)
		return
	}

	// Получаем счетчики абонента
	meters, err := getAbonentMeters(user.Account)
	if err != nil || len(meters) == 0 {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Не удалось получить информацию о счетчиках. Попробуйте позже.")
		api.Messages.Send(ctx, msg)
		return
	}

	// Для упрощения берем первый счетчик
	meter := meters[0]

	// Проверяем, что новые показания не меньше предыдущих
	lastReading, lastDate, _ := getLastSentReading(user.Account, meter.Code, meter.Prefix)
	if !lastReading.IsZero() && reading.LessThan(lastReading) {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText(fmt.Sprintf(
				"Новые показания (%s) меньше предыдущих (%s от %s).\n\n"+
					"Пожалуйста, проверьте и введите корректные показания:",
				reading.String(), lastReading.String(), lastDate,
			))
		api.Messages.Send(ctx, msg)
		return
	}

	// Сохраняем показания
	if err := saveSentMeterValue(user.Account, meter.Code, meter.Prefix, reading); err != nil {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Ошибка при сохранении показаний. Попробуйте позже.")
		api.Messages.Send(ctx, msg)
		return
	}

	// Сохраняем действие
	saveUserAction(userID, user.FirstName, user.LastName, user.Username, user.Account, 2, fmt.Sprintf("Передача показаний: %s", reading.String()))

	setState(chatID, StateIdle)

	reply := fmt.Sprintf(
		"Показания успешно переданы!\n\n"+
			"Лицевой счет: %d\n"+
			"Счетчик: %s\n"+
			"Показания: %s\n"+
			"Дата: %s\n\n"+
			"Выберите действие:",
		user.Account, meter.Title, reading.String(), time.Now().Format("02.01.2006 15:04"),
	)

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleMenuCommand(api *maxbot.Api, ctx context.Context, chatID int64, command string) {
	userID := fmt.Sprintf("%d", chatID)
	user, err := getUserByUserID(userID)
	if err != nil {
		log.Printf("Ошибка получения пользователя %d: %v", chatID, err)
		return
	}

	if user == nil {
		setState(chatID, StateWaitingForAccount)
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Сначала введите номер лицевого счета:")
		api.Messages.Send(ctx, msg)
		return
	}

	switch command {
	case "Передать показания":
		handleTransferReading(api, ctx, chatID, user)
	case "Узнать задолженность":
		handleGetDebt(api, ctx, chatID, user)
	case "История показаний":
		handleReadingHistory(api, ctx, chatID, user)
	case "Задать вопрос":
		handleAskQuestion(api, ctx, chatID, user)
	default:
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Выберите пункт из меню:")
		api.Messages.Send(ctx, msg)
	}
}

func handleTransferReading(api *maxbot.Api, ctx context.Context, chatID int64, user *User) {
	meters, err := getAbonentMeters(user.Account)
	if err != nil || len(meters) == 0 {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Не удалось получить информацию о счетчиках.")
		api.Messages.Send(ctx, msg)
		return
	}

	meter := meters[0]
	lastReading, lastDate, _ := getLastSentReading(user.Account, meter.Code, meter.Prefix)

	var lastInfo string
	if !lastReading.IsZero() {
		lastInfo = fmt.Sprintf(
			"\nПоследнее показание: %s (от %s)",
			lastReading.String(), lastDate,
		)
	} else {
		lastInfo = "\nЭто ваши первые показания"
	}

	setState(chatID, StateWaitingForReading)

	reply := fmt.Sprintf(
		"Передача показаний\n\n"+
			"Лицевой счет: %d\n"+
			"Счетчик: %s%s\n\n"+
			"Введите текущие показания счетчика:\n"+
			"(можно вводить дробные числа, например: 665.547)",
		user.Account, meter.Title, lastInfo,
	)

	msg := maxbot.NewMessage().SetChat(chatID).SetText(reply)
	if err := api.Messages.Send(ctx, msg); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleGetDebt(api *maxbot.Api, ctx context.Context, chatID int64, user *User) {
	abonent, err := getAbonent(user.Account)
	if err != nil || abonent == nil {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Не удалось получить информацию о задолженности.")
		api.Messages.Send(ctx, msg)
		return
	}

	reply := fmt.Sprintf(
		"Проверка задолженности\n\n"+
			"Лицевой счет: %d\n"+
			"Абонент: %s\n"+
			"Сальдо: %s\n\n"+
			"Выберите действие:",
		user.Account, abonent.FIO, abonent.Saldo,
	)

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleReadingHistory(api *maxbot.Api, ctx context.Context, chatID int64, user *User) {
	meters, err := getAbonentMeters(user.Account)
	if err != nil || len(meters) == 0 {
		msg := maxbot.NewMessage().
			SetChat(chatID).
			SetText("Не удалось получить историю показаний.")
		api.Messages.Send(ctx, msg)
		return
	}

	meter := meters[0]

	query := `
		SELECT "ПоследнееПоказание", "ДатаПередачиПоказания"
		FROM "ПереданныеПоказанияСчетчика"
		WHERE "ЛицевойСчет" = $1 AND "КодПрибораУчета" = $2 AND "ПрефиксПодразделения" = $3
		ORDER BY "ДатаПередачиПоказания" DESC
		LIMIT 5
	`
	rows, err := db.Query(query, user.Account, meter.Code, meter.Prefix)
	if err != nil {
		log.Printf("Ошибка получения истории: %v", err)
		return
	}
	defer rows.Close()

	var history strings.Builder
	history.WriteString(fmt.Sprintf("История показаний\n\nЛицевой счет: %d\nСчетчик: %s\n\n", user.Account, meter.Title))

	count := 0
	for rows.Next() {
		var reading decimal.Decimal
		var sentDate string
		if err := rows.Scan(&reading, &sentDate); err != nil {
			continue
		}
		count++
		history.WriteString(fmt.Sprintf(
			"%d. %s - %s\n",
			count, reading.String(), sentDate,
		))
	}

	if count == 0 {
		history.WriteString("История показаний пуста")
	}

	if err := sendUserMenu(api, ctx, chatID, history.String()); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}

func handleAskQuestion(api *maxbot.Api, ctx context.Context, chatID int64, user *User) {
	reply := "Задать вопрос\n\n" +
		"Напишите ваш вопрос, и оператор свяжется с вами в ближайшее время.\n\n" +
		"Или позвоните нам: 8-800-100-00-00"

	if err := sendUserMenu(api, ctx, chatID, reply); err != nil {
		log.Printf("Ошибка: %v", err)
	}
}
