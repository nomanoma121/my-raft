package main

import (
	"fmt"
	"log"
	"my-raft/cluster"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/rivo/tview"
)

func main() {
	// Redirect stdout/stderr to file to avoid corrupting TUI
	logFile, err := os.OpenFile("/tmp/raft-tui.log", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err == nil {
		log.SetOutput(logFile)
		defer logFile.Close()
		defer os.Remove("/tmp/raft-tui.log")
	}

	app := tview.NewApplication()
	manager := cluster.NewManager(3)

	// Handle Ctrl+C for cleanup
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		manager.Shutdown()
		app.Stop()
	}()

	// Start the cluster
	if err := manager.Start(); err != nil {
		panic(err)
	}
	defer manager.Shutdown()

	// ---- Actions (left) ----
	actions := tview.NewList().
		ShowSecondaryText(false)
	actions.SetBorder(true).SetTitle("Actions")

	// ---- Cluster State (right-top) ----
	clusterState := tview.NewTextView().
		SetDynamicColors(true)
	clusterState.SetBorder(true).SetTitle("Cluster State")

	// ---- Event Log (bottom) ----
	eventLog := tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(true).
		SetChangedFunc(func() {
			app.Draw()
		})
	eventLog.SetBorder(true).SetTitle("Event Log")

	// ---- Right layout ----
	right := tview.NewFlex().
		SetDirection(tview.FlexRow).
		AddItem(clusterState, 0, 1, false).
		AddItem(eventLog, 0, 2, false)

	// ---- Root ----
	root := tview.NewFlex().
		AddItem(actions, 0, 1, true).
		AddItem(right, 0, 2, false)

	// ---- Actions handlers ----
	actions.AddItem("Submit command", "", '1', nil)
	actions.AddItem("Add node", "", '2', nil)
	actions.AddItem("Remove node", "", '3', nil)
	actions.AddItem("Down node", "", '4', nil)
	actions.AddItem("Restart cluster", "", '5', nil)
	actions.AddItem("Quit", "", 'q', func() {
		app.Stop()
	})

	// ---- Update loop ----
	go func() {
		time.Sleep(10000 * time.Millisecond) // Wait for initial render
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()

		for range ticker.C {
			updateClusterState(manager, clusterState)
			updateEventLog(manager, eventLog)
			app.Draw()
		}
	}()

	if err := app.SetRoot(root, true).
		EnableMouse(true).
		Run(); err != nil {
		panic(err)
	}
}

func updateClusterState(manager *cluster.Manager, view *tview.TextView) {
	states := manager.GetNodeStates()
	var sb strings.Builder

	sb.WriteString("Nodes:\n")
	for _, state := range states {
		color := "[white]"
		switch state.State {
		case "LEADER":
			color = "[green]"
		case "CANDIDATE":
			color = "[yellow]"
		case "DOWN":
			color = "[red]"
		}
		sb.WriteString(fmt.Sprintf("  %sNode %d: %s (term=%d)[-]\n", color, state.ID, state.State, state.Term))
	}

	sb.WriteString(fmt.Sprintf("\nTotal nodes: %d\n", manager.GetNumNodes()))

	view.SetText(sb.String())
}

func updateEventLog(manager *cluster.Manager, view *tview.TextView) {
	events := manager.GetEvents()
	var sb strings.Builder

	// Show latest 20 events
	start := 0
	if len(events) > 20 {
		start = len(events) - 20
	}

	for i := start; i < len(events); i++ {
		sb.WriteString(fmt.Sprintf("[%s] %s\n",
			events[i].Timestamp.Format("15:04:05"),
			events[i].Message))
	}

	view.SetText(sb.String())
	view.ScrollToEnd()
}


