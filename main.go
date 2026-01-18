package main

import (
	"fmt"
	"my-raft/cluster"
	"my-raft/raft"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/gdamore/tcell/v2"
	"github.com/rivo/tview"
)

func main() {
	// Set silent mode for TUI
	raft.SetLogMode("silent")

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

	// ---- Event Log (right-middle) ----
	eventLog := tview.NewTextView().
		SetDynamicColors(true).
		SetScrollable(true).
		SetChangedFunc(func() {
			app.Draw()
		})
	eventLog.SetBorder(true).SetTitle("Event Log")

	// ---- Input area (left-bottom) ----
	inputField := tview.NewInputField().
		SetLabel("> ").
		SetFieldWidth(0)
	inputField.SetBorder(true).SetTitle("Input (press Enter to submit)")
	
	currentAction := ""
	var downNodeID int
	
	inputField.SetDoneFunc(func(key tcell.Key) {
		if key == tcell.KeyEnter {
			text := inputField.GetText()
			inputField.SetText("")
			
			if currentAction == "" {
				return
			}
			
			switch currentAction {
			case "submit":
				if text != "" {
					go manager.Submit(text)
				}
				currentAction = ""
				inputField.SetLabel("> ")
				inputField.SetTitle("Input (press Enter to submit)")
				app.SetFocus(actions)
			case "remove":
				var nodeID int
				if _, err := fmt.Sscanf(text, "%d", &nodeID); err == nil {
					go manager.RemoveNode(nodeID)
				}
				currentAction = ""
				inputField.SetLabel("> ")
				inputField.SetTitle("Input (press Enter to submit)")
				app.SetFocus(actions)
			case "down-id":
				// First input: Node ID
				if _, err := fmt.Sscanf(text, "%d", &downNodeID); err == nil {
					currentAction = "down-duration"
					inputField.SetLabel("Duration (ms): ")
					inputField.SetTitle("Down Node - Duration (press Enter)")
				} else {
					currentAction = ""
					inputField.SetLabel("> ")
					inputField.SetTitle("Input (press Enter to submit)")
					app.SetFocus(actions)
				}
			case "down-duration":
				// Second input: Duration
				var duration int
				if _, err := fmt.Sscanf(text, "%d", &duration); err == nil {
					go manager.DownNode(downNodeID, duration)
				}
				currentAction = ""
				inputField.SetLabel("> ")
				inputField.SetTitle("Input (press Enter to submit)")
				app.SetFocus(actions)
			}
		}
	})

	// ---- Left layout (Actions + Input) ----
	left := tview.NewFlex().
		SetDirection(tview.FlexRow).
		AddItem(actions, 0, 1, true).
		AddItem(inputField, 3, 0, false)

	// ---- Right layout ----
	right := tview.NewFlex().
		SetDirection(tview.FlexRow).
		AddItem(clusterState, 0, 1, false).
		AddItem(eventLog, 0, 2, false)

	// ---- Root ----
	root := tview.NewFlex().
		AddItem(left, 0, 1, true).
		AddItem(right, 0, 2, false)

	// ---- Actions handlers ----
	actions.AddItem("Submit command", "", '1', func() {
		currentAction = "submit"
		inputField.SetLabel("Command: ")
		inputField.SetTitle("Submit Command (press Enter)")
		app.SetFocus(inputField)
	})
	actions.AddItem("Add node", "", '2', func() {
		go manager.AddNode()
	})
	actions.AddItem("Remove node", "", '3', func() {
		currentAction = "remove"
		inputField.SetLabel("Node ID: ")
		inputField.SetTitle("Remove Node (press Enter)")
		app.SetFocus(inputField)
	})
	actions.AddItem("Down node", "", '4', func() {
		currentAction = "down-id"
		inputField.SetLabel("Node ID: ")
		inputField.SetTitle("Down Node - Node ID (press Enter)")
		app.SetFocus(inputField)
	})
	actions.AddItem("Restart cluster", "", '5', func() {
		go manager.Restart()
	})
	actions.AddItem("Quit", "", 'q', func() {
		app.Stop()
	})

	// ---- Update loop ----
	go func() {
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


