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
	actions.AddItem("Submit command", "", '1', func() {
		// Create input form
		form := tview.NewForm()
		form.AddInputField("Command:", "", 50, nil, nil)
		form.AddButton("Submit", func() {
			input := form.GetFormItem(0).(*tview.InputField)
			command := input.GetText()
			if command != "" {
				go manager.Submit(command)
			}
			app.SetRoot(root, true).SetFocus(actions)
		})
		form.AddButton("Cancel", func() {
			app.SetRoot(root, true).SetFocus(actions)
		})
		form.SetBorder(true).SetTitle("Submit Command")
		app.SetRoot(form, true)
	})
	actions.AddItem("Add node", "", '2', func() {
		go manager.AddNode()
	})
	actions.AddItem("Remove node", "", '3', func() {
		// Create input form
		form := tview.NewForm()
		form.AddInputField("Node ID:", "", 20, nil, nil)
		form.AddButton("Submit", func() {
			input := form.GetFormItem(0).(*tview.InputField)
			text := input.GetText()
			if text != "" {
				var nodeID int
				if _, err := fmt.Sscanf(text, "%d", &nodeID); err == nil {
					go manager.RemoveNode(nodeID)
				}
			}
			app.SetRoot(root, true).SetFocus(actions)
		})
		form.AddButton("Cancel", func() {
			app.SetRoot(root, true).SetFocus(actions)
		})
		form.SetBorder(true).SetTitle("Remove Node")
		app.SetRoot(form, true)
	})
	actions.AddItem("Down node", "", '4', func() {
		// Create input form
		form := tview.NewForm()
		form.AddInputField("Node ID:", "", 20, nil, nil)
		form.AddInputField("Duration (ms):", "", 20, nil, nil)
		form.AddButton("Submit", func() {
			nodeIDInput := form.GetFormItem(0).(*tview.InputField)
			durationInput := form.GetFormItem(1).(*tview.InputField)
			nodeIDStr := nodeIDInput.GetText()
			durationStr := durationInput.GetText()
			if nodeIDStr != "" && durationStr != "" {
				var nodeID, duration int
				if _, err := fmt.Sscanf(nodeIDStr, "%d", &nodeID); err == nil {
					if _, err := fmt.Sscanf(durationStr, "%d", &duration); err == nil {
						go manager.DownNode(nodeID, duration)
					}
				}
			}
			app.SetRoot(root, true).SetFocus(actions)
		})
		form.AddButton("Cancel", func() {
			app.SetRoot(root, true).SetFocus(actions)
		})
		form.SetBorder(true).SetTitle("Down Node")
		app.SetRoot(form, true)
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


