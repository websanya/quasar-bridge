package bridge

import (
	"strings"

	"github.com/skrashevich/quasar-bridge/internal/dialogue"
)

func resumeQuestion(text string) bool {
	s := strings.TrimPrefix(voiceWords(text), "ну ")
	if strings.HasPrefix(s, "что ты ") {
		s = strings.TrimPrefix(s, "что ")
	}
	switch s {
	case "ты уже подумала", "ты уже подумал", "уже подумала", "уже подумал", "ты подумала", "ты подумал",
		"что надумала", "что надумал", "ты надумала", "ты надумал", "что с ответом", "ты уже ответила", "ответ готов", "ответь на предыдущий вопрос", "вернись к вопросу", "продолжи ответ", "продолжай ответ":
		return true
	}
	return false
}

func canInterruptQuestion(text string) bool {
	s := searchWords(text)
	followup := dialogue.IsFollowup(text) && !strings.HasPrefix(s, "почему ") && !strings.HasPrefix(s, "зачем ")
	if resumeQuestion(text) || followup || refersBack(s) || personalRequest(s) || commandWords.MatchString(s) || needsAssistant(RouteDecision{}, text) ||
		wordIn(s, "напиши", "отошли", "сообщение", "телеграм", "telegram", "таймер", "будильник", "позвони", "купи", "закажи", "запиши", "сохрани", "прочитай") ||
		wordIn(s, "я", "меня", "мне", "мной", "мною", "мы", "нас", "нам", "нами", "мой", "моя", "мое", "мои", "мою", "моего", "моей", "моему", "моим", "моими", "моем", "моих", "наш", "наша", "наше", "наши", "нашего", "нашей", "наших", "нашу", "нашему", "нашим", "нашими", "нашем") {
		return false
	}
	first, _, _ := strings.Cut(s, " ")
	return wordIn(first, "как", "какие", "какой", "какая", "какое", "почему", "зачем", "сколько", "когда", "что", "чем", "кто", "где", "куда", "откуда", "подскажи", "расскажи", "объясни")
}
