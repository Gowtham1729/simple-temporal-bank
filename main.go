package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run . [worker|trigger]")
		os.Exit(1)
	}

	switch os.Args[1] {
	case "worker":
		runWorker()
	case "trigger":
		runTrigger()
	default:
		fmt.Printf("Unknown command: %s. Expected 'worker' or 'trigger'\n", os.Args[1])
		os.Exit(1)
	}
}

func runWorker() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	w := worker.New(c, "money-transfer", worker.Options{})

	w.RegisterWorkflow(MoneyTransferWorkflow)
	w.RegisterActivity(DebitActivity)
	w.RegisterActivity(CreditActivity)
	w.RegisterActivity(RefundDebitActivity)
	w.RegisterActivity(UndoCreditActivity)

	log.Println("Starting Temporal worker...")
	err = w.Run(worker.InterruptCh())
	if err != nil {
		log.Fatalln("Unable to start worker", err)
	}
}

func runTrigger() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		log.Fatalln("Unable to create client", err)
	}
	defer c.Close()

	input := MoneyTransferInput{
		FromAccountID: "alice",
		ToAccountID:   "bob",
		Amount:        "100.00",
	}

	options := client.StartWorkflowOptions{
		ID:        "transfer-workflow-id-" + fmt.Sprintf("%d", time.Now().Unix()),
		TaskQueue: "money-transfer",
	}

	log.Printf("Triggering money transfer workflow for account: %s -> %s ($%s)...\n", input.FromAccountID, input.ToAccountID, input.Amount)
	we, err := c.ExecuteWorkflow(context.Background(), options, MoneyTransferWorkflow, input)
	if err != nil {
		log.Fatalln("Unable to execute workflow", err)
	}

	log.Printf("Started workflow. WorkflowID: %s, RunID: %s\n", we.GetID(), we.GetRunID())

	var result error
	err = we.Get(context.Background(), &result)
	if err != nil {
		log.Fatalln("Workflow failed:", err)
	}

	log.Println("Workflow completed successfully!")
}
