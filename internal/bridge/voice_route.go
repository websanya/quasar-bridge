package bridge

import (
	"regexp"
	"strings"

	"github.com/skrashevich/quasar-bridge/internal/dialogue"
)

// Keep questions about a device separate from instructions to operate it.
// Go regexp word boundaries only understand ASCII.
const timerNumber = `([0-9]+|один|одну|одна|два|две|три|четыре|пять|шесть|семь|восемь|девять|десять|одиннадцать|двенадцать|тринадцать|четырнадцать|пятнадцать|шестнадцать|семнадцать|восемнадцать|девятнадцать|двадцать|тридцать|сорок|пятьдесят|шестьдесят|семьдесят|восемьдесят|девяносто|сто|полтора|полторы)`
const timerPart = `(полчаса|полминуты|четверть часа|(` + timerNumber + ` ){0,3}(час(а|ов)?|минут[ыуа]?|секунд[ыуа]?|сутки|суток))`

var (
	timerDuration = regexp.MustCompile(`^` + timerPart + `( (и )?` + timerPart + `){0,2}$`)
	timerStatus   = regexp.MustCompile(`^((ты )?(уже )?(проверь|проверяй|проверил[аи]?|проверял[аи]?|посмотри|покажи|поставил[аи]?|завел[аи]?|установил[аи]?|включил[аи]?|выключил[аи]?|отменил[аи]?) (ли )?(ты )?(мой |все |активные )?таймеры?|` +
		`что (там )?с (моим )?таймером|статус таймера|таймер (работает|идет|включен|запущен|сработал|готов|поставлен|остановлен)|` +
		`(активен|работает|идет|включен|запущен|сработал|поставлен|есть) (ли )?(у меня )?таймер|(когда|через сколько) (у меня )?(закончится|сработает|прозвенит) таймер|` +
		`какие (у меня )?(стоят |есть )?таймеры|(проверь |скажи |посмотри )?сколько (еще )?((времени )?осталось( времени)? )?(на таймере|до (конца |окончания )?таймера))$`)
	timerAction     = regexp.MustCompile(`^((поставь|поставить|ставь|запусти|заведи|включи|установи|создай|выключи|отключи|отмени|сними|останови|удали|сбрось|приостанови|возобнови|продолжи|перезапусти|измени|продли) (мне )?(этот |мой |все |новый |еще один )?таймер(ы)?( |$)|таймер (на |включи$|выключи$|отмени$|останови$|продолжи$|проверь$)|пауза таймера$|добавь (к таймеру|таймер)( |$))`)
	commandWords    = regexp.MustCompile(`(^| )(включи|выключи|включай|выключай|поставь|поставить|ставь|запусти|запускай|заведи|останови|удали|отмени|отправь|отправляй|погаси|открой|закрой|сделай|прибавь|убавь|воспроизведи|покажи|установи|напомни|продолжи|переключи)( |$)`)
	negativeCommand = regexp.MustCompile(`(^| )не (включ|выключ|постав|став|запуск|завод|остана|удал|отмен|отправ|гаси|трогай|откр|закр|делай|меняй|воспроизвод|напоминай|переключ|надо|нужно|хочу)`)
	explanation     = regexp.MustCompile(`(^| )(как (мне |можно )?(включ|выключ|постав|настро|отмен|отключ|работает|удал|управля|запуст)|что такое |что (означает|значит|будет если|произойдет если) |зачем нужен |объясни как |(переведи|объясни|разбери|повтори|произнеси|исправь|напиши) (слова |фразу |команду ))`)
	deviceState     = regexp.MustCompile(`^(останови будильник|когда (у меня )?(прозвенит |сработает )?будильник|что (сейчас )?играет|что за (песня|трек)|какая (сейчас )?(громкость|песня)|сколько (еще )?осталось (на|до) будильник|какие (у меня )?(стоят |есть )?будильник|на (сколько|какое время) (стоит |заведен )?будильник|который час|сколько (сейчас )?времени)`)
)

func timerIntent(s string) bool {
	if timerStatus.MatchString(strings.TrimPrefix(s, "а ")) {
		return true
	}
	if !timerAction.MatchString(s) || wordIn(s, "не", "если", "как", "зачем", "фразу", "слово", "команду") {
		return false
	}
	// A conjunction is valid inside a duration but not between two actions.
	action, duration, timed := strings.Cut(s, " на ")
	if wordIn(action, "и", "а", "потом", "затем") {
		return false
	}
	_, rest, _ := strings.Cut(action, " ")
	if !strings.HasPrefix(s, "таймер ") && commandWords.MatchString(rest) {
		return false
	}
	return !timed || timerDuration.MatchString(duration)
}

func voiceWords(text string) string {
	s := strings.Join(strings.Fields(strings.NewReplacer(",", " ", "!", " ", "?", " ", ":", " ").Replace(dialogue.Normalize(text))), " ")
	if rest, ok := strings.CutPrefix(s, "яндекс "); ok && !strings.HasPrefix(rest, "музык") && !strings.HasPrefix(rest, "плюс") {
		s = rest
	}
	for _, prefix := range []string{"алиса ", "пожалуйста "} {
		s = strings.TrimPrefix(s, prefix)
	}
	return strings.TrimSuffix(s, " пожалуйста")
}
func companionPhrase(text string) string {
	if s := nightlightCommand(text); s != "" {
		return s
	}
	fields := strings.Fields(voiceWords(text))
	if len(fields) == 2 && (fields[0] == "ночник" || fields[0] == "подсветку" || fields[0] == "рассвет") && (fields[1] == "включи" || fields[1] == "выключи") {
		return fields[1] + " " + fields[0]
	}
	return text
}

func voiceIntent(text string) (RouteDecision, bool) {
	s := voiceWords(text)
	switch {
	case commandWords.MatchString(s) && containsOne(s, []string{"фраза ", "фразу ", "команда ", "команду ", "цитата ", "скажу ", "если сказать ", "переведи ", "объясни ", "расскажи как ", "повтори за мной ", "как сказать "}):
		return RouteDecision{Route: "llm", Source: "explanation"}, true
	case (negativeCommand.MatchString(s) && strings.Contains(s, " а ") && commandWords.MatchString(s)) || (strings.Contains(s, " не ") && commandWords.MatchString(s) && !negativeCommand.MatchString(s)):
		return RouteDecision{Route: "clarify", Source: "ambiguous_target"}, true
	case negativeCommand.MatchString(s) || explanation.MatchString(s) || strings.HasPrefix(s, "почему ") && commandWords.MatchString(s):
		return RouteDecision{Route: "llm", Source: "explanation"}, true
	case timerIntent(s):
		return RouteDecision{Route: "yandex", Source: "native_timer"}, true
	case timerAction.MatchString(s) && wordIn(s, "и", "а", "потом", "затем"):
		return RouteDecision{Route: "clarify", Source: "ambiguous_target"}, true
	case strings.HasPrefix(s, "таймер на "):
		return RouteDecision{Route: "llm", Source: "explanation"}, true
	case strings.HasPrefix(s, "спроси у алисы ") || strings.HasPrefix(s, "спроси яндекс ") || deviceState.MatchString(s):
		return RouteDecision{Route: "yandex", Source: "native_service"}, true
	case s == "алис" || s == "алиса" || s == "тише" || s == "громче" || s == "потише" || s == "погромче" || s == "хватит" || s == "пауза" || s == "стоп" || s == "остановись":
		return RouteDecision{Route: "yandex", Source: "speaker_control"}, true
	case s == "включи" || s == "выключи" || s == "поставь" || s == "удали" || s == "отправь" || s == "запусти":
		return RouteDecision{Route: "clarify", Source: "missing_target"}, true
	}
	return RouteDecision{}, false
}

// Only ambiguous actions need a remote routing call. Ordinary questions do
// not receive tools that can change device or account state.
func needsClassifier(text string) bool {
	s := voiceWords(text)
	return commandWords.MatchString(s) || strings.HasPrefix(s, "давай ") || strings.HasPrefix(s, "хочу послушать")
}
func needsAssistant(d RouteDecision, text string) bool {
	if d.Source == "explanation" {
		return false
	}
	switch d.Source {
	case "bridge_configuration", "dialogue_retry", "dialogue_reset":
		return true
	}
	switch d.Rule {
	case "companion_queries", "vague_apple_music_llm", "bridge_updates", "music_from_site", "assistant_readonly", "tts_markup":
		return true
	}
	s := voiceWords(text)
	return containsOne(s, []string{"новост", "брифинг", "погод", "прогноз", "курс доллара", "курс евро", "сейчас в", "цена сегодня", "найди информацию", "поищи", "воздуха", "радио", "напомни", "пейджер", "сайт", "https://", "http://", "в интернете", "в сети", "найди в", "телеграм", "наушник", "подсветк", "ночник", "голосом", "в истории", "эпл музык", "apple music"})
}
