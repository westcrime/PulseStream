package main

import (
	"context"
	"log"
	nethttp "net/http"
	"os"

	"github.com/westcrime77/PulseStream/pkg/http"
	"github.com/westcrime77/PulseStream/pkg/kafka"
	"github.com/westcrime77/PulseStream/pkg/logger"
	httphandler "github.com/westcrime77/PulseStream/services/processor/internal/http/handlers"
	kafkahandler "github.com/westcrime77/PulseStream/services/processor/internal/kafka"
	"go.uber.org/fx"

	"github.com/westcrime77/PulseStream/pkg/config"
)

func main() {
	wd, _ := os.Getwd()
	log.Println("working dir:", wd)
	if err := config.LoadDotEnv(); err != nil {
		log.Fatalf("failed to load env file: %v", err)
	}

	kafkaCfg, err := config.LoadKafka()
	if err != nil {
		log.Fatalf("failed to load kafka config: %v", err)
	}

	httpCfg, err := config.LoadHttp()
	if err != nil {
		log.Fatalf("failed to load http config: %v", err)
	}

	application := fx.New(
		fx.Supply(kafkaCfg, httpCfg),

		fx.Provide(
			fx.Annotate(
				func() logger.StdLogger { return logger.StdLogger{Logger: log.Default()} },
				fx.As(new(http.Logger)),
				fx.As(new(kafka.Logger)),
				fx.As(new(kafkahandler.Logger)),
			),

			kafka.NewWriter,
			kafka.NewReader,
			kafkahandler.New,

			fx.Annotate(
				func() nethttp.Handler { return httphandler.Routes() },
			),

			http.NewServer,
		),

		fx.Invoke(func(h *kafkahandler.Handler) {
			ctx := context.Background()
			h.Run(ctx)
		}),
	)

	application.Run()
}
