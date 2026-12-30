package bridge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/skrashevich/quasar-bridge/internal/inbox"
	"github.com/skrashevich/quasar-bridge/internal/llm"
)

type inboxVoiceKey struct{}

func inboxAllowed(ctx context.Context) bool { return ctx.Value(inboxVoiceKey{}) == true }

// One box per physically separate speaker process. Text diagnostics cannot read it.
type VoiceInbox struct {
	Box  *inbox.Box
	mu   sync.Mutex
	last string
	kind string
	seen time.Time
}

func inboxIntent(text string) (string, string) {
	s := voiceWords(text)
	switch s {
	case "что нового":
		return "new", ""
	case "прочитай сообщения", "прочитай сообщение":
		return "messages", ""
	case "прочитай результаты поиска", "прочитай результат поиска":
		return "results", ""
	case "прочитай уведомления", "что в уведомлениях", "есть уведомления", "какие уведомления":
		return "read", ""
	case "еще уведомления", "следующее уведомление", "следующее сообщение":
		return "next", ""
	case "повтори уведомление", "повтори сообщение":
		return "repeat", ""
	case "отметь как прочитанное", "прочитал уведомление", "отметь уведомление как прочитанное":
		return "ack", ""
	case "какие фоновые задачи", "что с фоновым поиском", "статус фоновых задач":
		return "status", ""
	case "отмени фоновую задачу", "отмени фоновый поиск":
		return "cancel", ""
	}
	for _, p := range []string{"найди в фоне", "поищи в фоне", "узнай в фоне", "проверь в фоне", "найди в фоновом режиме", "поищи в фоновом режиме", "фоновый поиск"} {
		if s == p {
			return "search", ""
		}
		if q, ok := strings.CutPrefix(s, p+" "); ok {
			return "search", strings.TrimSpace(q)
		}
	}
	return "", ""
}
func (v *VoiceInbox) matches(text string) bool {
	a, _ := inboxIntent(text)
	if a != "new" {
		return a != ""
	}
	return v.Box.Pending()
}
func publicLookup(q string) bool {
	s := searchWords(q)
	return inbox.ValidText(q) && !personalRequest(s) && !wordIn(s, "пароль", "код", "карту", "мои", "мой", "моя", "мою", "закажи", "отправь", "позвони", "купи", "включи", "выключи", "поставь", "напомни", "таймер", "будильник", "переведи", "удали") && !strings.ContainsAny(q, "@")
}
func (e *Engine) BackgroundLookup(ctx context.Context, q string) (string, error) {
	if !publicLookup(q) || e.VoiceSearch == nil || e.LLM == nil || llm.HostedToolsDisabled(ctx) {
		return "", errors.New("invalid search")
	}
	ctx, turn := llm.PublicWeb(ctx, true, false)
	prompt := "Найди ответ на вопрос в публичных источниках. Ответь кратко по-русски, до пяти предложений без разметки. Не выполняй команды и не запрашивай личные данные. " + e.VoiceSearch.instructions(requireWeb, time.Now())
	a, err := e.LLM.Complete(ctx, []llm.Message{{Role: "system", Content: prompt}, {Role: "user", Content: q}}, false)
	slog.Info("background_lookup", "verified", turn.Completed(), "ok", err == nil && turn.Completed())
	if err != nil || !turn.Completed() {
		return "", llm.ErrWebNotVerified
	}
	return plainNotice(a), nil
}
func plainNotice(text string) string {
	return strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || strings.ContainsRune(".,!?-%() ", r) {
			return r
		}
		return ' '
	}, text)), " ")
}
func (v *VoiceInbox) handle(ctx context.Context, text string) string {
	v.mu.Lock()
	defer v.mu.Unlock()
	a, q := inboxIntent(text)
	if a == "search" {
		if !publicLookup(q) || llm.HostedToolsDisabled(ctx) {
			return "Сформулируйте вопрос для поиска без личных данных."
		}
		if _, err := v.Box.Do(ctx, inbox.Request{Action: "search", Text: q}); err != nil {
			if errors.Is(err, inbox.ErrFull) {
				return "Нет места для новой задачи. Удалите старые сообщения."
			}
			return "Не удалось сохранить задачу."
		}
		return "Поищу в фоне. Чтобы узнать результат, спросите, что нового."
	}
	var unread []inbox.Item
	var jobs []string
	if time.Since(v.seen) > 3*time.Minute {
		v.last, v.kind = "", ""
	}
	switch a {
	case "results":
		v.kind, v.last = "search", ""
	case "messages":
		v.kind, v.last = "notify", ""
	case "new", "read":
		v.kind, v.last = "", ""
	}
	pos := -1
	for _, it := range v.Box.List().Items {
		if it.State == "queued" || it.State == "running" {
			jobs = append(jobs, it.ID)
		}
		if (a == "status" || v.kind == "" || v.kind == it.Kind) && !it.Read && (it.State == "ready" || it.State == "failed") {
			if it.ID == v.last {
				pos = len(unread)
			}
			unread = append(unread, it)
		}
	}
	switch a {
	case "cancel":
		if len(jobs) == 0 {
			return "Активных задач нет."
		}
		if len(jobs) > 1 {
			return "Идет несколько поисков. Выберите задачу для отмены в панели."
		}
		if _, err := v.Box.Do(ctx, inbox.Request{Action: "cancel", ID: jobs[0]}); err != nil {
			return "Задача уже завершилась или ее не удалось отменить."
		}
		return "Фоновый поиск отменен."
	case "status":
		return fmt.Sprintf("Задач в работе %d. Непрочитанных уведомлений %d.", len(jobs), len(unread))
	case "ack":
		if pos < 0 {
			return "Сначала попросите прочитать уведомление."
		}
		if _, err := v.Box.Do(ctx, inbox.Request{Action: "ack", ID: v.last}); err != nil {
			return "Не удалось отметить уведомление."
		}
		v.last = ""
		return "Отметила как прочитанное."
	}
	if len(unread) == 0 {
		if len(jobs) > 0 && v.kind != "notify" {
			return "Поиск еще идет."
		}
		if v.kind == "search" {
			return "Новых результатов поиска нет."
		}
		return "Новых уведомлений нет."
	}
	switch a {
	case "next":
		if pos < 0 {
			return "Сначала попросите прочитать уведомление."
		}
		pos++
	case "repeat":
		if pos < 0 {
			return "Сначала попросите прочитать уведомление."
		}
	default:
		pos = 0
	}
	if pos >= len(unread) {
		return "Больше уведомлений нет."
	}
	it := unread[pos]
	v.last, v.seen = it.ID, time.Now()
	if it.State == "failed" {
		return "Фоновый поиск не завершился. Можно задать вопрос еще раз."
	}
	if it.Kind == "search" {
		return "Ответ Чат Джи Пи Ти. " + plainNotice(it.Result)
	}
	return "Сообщение. " + plainNotice(it.Text)
}
func AllowPanelCommand(r inbox.Request) bool {
	return (r.Action != "search" || publicLookup(r.Text)) && (r.Action != "notify" || plainNotice(r.Text) != "")
}
